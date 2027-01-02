using System.Buffers;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET.Relay;

/// <summary>Passes on a track from its publisher to everyone who has subscribed, as it is. Other publishers can have the same track. An object that comes again isn't passed on.</summary>
/// <param name="from">What comes from the publisher.</param>
/// <param name="findJoiner">Returns what brings it together with what the others send. It can be another one after an object.</param>
/// <param name="onObject">Called for each object that comes in, before it's passed on.</param>
internal sealed class TrackForwarder(Subscription from, Func<SubgroupJoiner> findJoiner, Action<Location>? onObject = null)
{
    private const int MinBufferSize = 4096;

    private ChannelReader<ObjectDatagram> _datagrams = null!;
    private bool _isLost;

    /// <summary>
    /// Goes on until the publisher has ended the track or left, and returns what the subscribers should hear about that. What was open when its connection ended
    /// stays open, until <see cref="SubgroupJoiner.CutOffHeld"/>.
    /// </summary>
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
            var location = new Location(datagram.GroupId, datagram.ObjectId);
            onObject?.Invoke(location);
            SubgroupJoiner to = findJoiner();
            if (to.Passed.TryAdd(location))
            {
                to.Track.TrySend(datagram);
            }

            from.Return(datagram);
        }
    }

    private async Task ForwardAsync(SubgroupReader subgroup)
    {
        JoinedStream stream = findJoiner().Join(subgroup.Header);
        bool isComplete = await CopyAsync(subgroup, async payload =>
        {
            while (!await stream.SendAsync(subgroup.ObjectId, payload, subgroup.Properties, subgroup.Status, from.Dropped).ConfigureAwait(false))
            {
                stream = findJoiner().Join(subgroup.Header with { StartsSubgroup = subgroup.Header.StartsSubgroup && stream.IsEmpty });
            }
        }).ConfigureAwait(false);
        if (!isComplete && _isLost)
        {
            stream.Hold();
        }
        else
        {
            stream.End(isComplete);
        }
    }

    /// <summary>Keeps what came before in the current group, for the subscribers that ask for it. Only the first publisher's objects are for that.</summary>
    private async Task KeepMissedAsync()
    {
        SubgroupJoiner to = findJoiner();
        bool isFirst = to.First == from;
        try
        {
            if (from.Missed is { } coming && await coming.WaitAsync(from.Dropped).ConfigureAwait(false) is { } missed)
            {
                if (!isFirst)
                {
                    missed.Cancel();
                    return;
                }

                await CopyAsync(missed, payload =>
                {
                    to.Track.Keep(missed.Header, missed.ObjectId, payload.Span, missed.Properties.Span);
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
            if (isFirst)
            {
                to.Track.EndMissed();
            }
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
                onObject?.Invoke(new(subgroup.Header.GroupId, subgroup.ObjectId));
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
        catch (QuicException e) when (e.IsConnectionLost)
        {
            _isLost = true;
            return false;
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
