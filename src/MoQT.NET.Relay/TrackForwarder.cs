using System.Buffers;
using System.Threading.Channels;

namespace MoQT.NET.Relay;

/// <summary>Passes on a track from its publisher to everyone who has subscribed, as it is. Only an object that comes again isn't passed on.</summary>
internal sealed class TrackForwarder(Subscription from, PublishedTrack to, PassedObjects passed)
{
    private const int MinBufferSize = 4096;

    private ChannelReader<ObjectDatagram> _datagrams = null!;

    /// <summary>Goes on until the publisher has ended the track or left, and returns what the subscribers should hear about that.</summary>
    public async Task<PublishDoneStatus> RunAsync()
    {
        _datagrams = from.ReadDatagrams();
        from.ReadDatagrams(ForwardDatagrams);
        ForwardDatagrams(); // Those that came before.
        List<Task> open = [KeepMissedAsync()];
        await foreach (SubgroupReader subgroup in from.ReadSubgroupsAsync(CancellationToken.None).ConfigureAwait(false))
        {
            open.RemoveAll(task => task.IsCompletedSuccessfully);
            open.Add(ForwardAsync(subgroup)); // They don't wait for each other.
        }

        await Task.WhenAll(open).ConfigureAwait(false);
        return from.IsMalformed ? PublishDoneStatus.MalformedTrack // Section "Malformed Tracks": a relay ends the subscriptions with this status.
            : (await from.Done.ConfigureAwait(false))?.Status == PublishDoneStatus.TrackEnded ? PublishDoneStatus.TrackEnded
            : PublishDoneStatus.InternalError;
    }

    private void ForwardDatagrams()
    {
        while (_datagrams.TryRead(out ObjectDatagram datagram))
        {
            if (passed.TryAdd(new(datagram.GroupId, datagram.ObjectId)))
            {
                to.TrySend(datagram);
            }

            from.Return(datagram);
        }
    }

    private async Task ForwardAsync(SubgroupReader subgroup)
    {
        SubgroupWriter writer = to.StartSubgroup(subgroup.Header); // Even if its first object isn't here yet, so that later ones know that there is an earlier one.
        bool hasStarted = false;
        bool isComplete = await CopyAsync(subgroup, async payload =>
        {
            hasStarted |= passed.TryAdd(new(subgroup.Group, subgroup.ObjectId)); // From the first new one on, everything goes out, because a stream can't leave out objects.
            writer.HasObjects |= !hasStarted;
            if (hasStarted)
            {
                await to.WaitForRoomAsync(writer, from.Dropped).ConfigureAwait(false);
                to.Send(writer, subgroup.ObjectId, payload.Span, subgroup.Properties.Span, subgroup.Status);
            }
        }).ConfigureAwait(false);
        to.End(writer, isComplete);
    }

    /// <summary>Keeps what came before in the current group, for the subscribers that ask for it.</summary>
    private async Task KeepMissedAsync()
    {
        try
        {
            if (from.Missed is { } coming && await coming.WaitAsync(from.Dropped).ConfigureAwait(false) is { } missed)
            {
                await CopyAsync(missed, payload =>
                {
                    to.Keep(missed.Header, missed.ObjectId, payload.Span, missed.Properties.Span);
                    return ValueTask.CompletedTask;
                }).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Nobody wants the track any more.
        }
        finally
        {
            to.EndMissed();
        }
    }

    /// <summary>Hands on each object. Returns false if the rest doesn't come, or if one of them is too large.</summary>
    private async Task<bool> CopyAsync(SubgroupReader subgroup, Func<ReadOnlyMemory<byte>, ValueTask> send)
    {
        byte[] buffer = [];
        try
        {
            while (await subgroup.ReadAnyAsync().ConfigureAwait(false))
            {
                if (subgroup.PayloadLength > (ulong)from.MaxObjectSize)
                {
                    subgroup.Cancel();
                    return false;
                }

                int size = (int)subgroup.PayloadLength;
                for (int length = 0; length < size;)
                {
                    if (length == buffer.Length)
                    {
                        buffer = Grow(buffer, size); // Only for bytes that arrive, because the length can be wrong.
                    }

                    length += await subgroup.ReadPayloadAsync(buffer.AsMemory(length)).ConfigureAwait(false);
                }

                await send(buffer.AsMemory(0, size)).ConfigureAwait(false);
            }

            return true;
        }
        catch (Exception e) when (e is MoqtException or OperationCanceledException)
        {
            return false; // The publisher gave it up or has left, or it broke a rule.
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static byte[] Grow(byte[] buffer, int size)
    {
        byte[] larger = ArrayPool<byte>.Shared.Rent((int)Math.Min(size, Math.Max(MinBufferSize, buffer.Length * 2L)));
        buffer.CopyTo(larger, 0);
        ArrayPool<byte>.Shared.Return(buffer);
        return larger;
    }
}
