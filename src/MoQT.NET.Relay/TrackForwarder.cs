using System.Buffers;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET.Relay;

/// <summary>Passes on a track from its publisher to everyone who has subscribed, as it is. Other publishers can have the same track. An object that comes again isn't passed on.</summary>
/// <param name="from">What comes from the publisher.</param>
/// <param name="findJoiner">Returns what brings it together with what the others send. It can be another one after an object.</param>
/// <param name="onObject">Called for each object that comes in, before it's passed on.</param>
/// <param name="publisher">Who the publisher is. If it's back, the subscribers need what came in between.</param>
internal sealed class TrackForwarder(Subscription from, Func<SubgroupJoiner> findJoiner, Action<Location>? onObject = null, TrackPublisher? publisher = null)
{
    private const int MinBufferSize = 4096;

    private ChannelReader<ObjectDatagram> _datagrams = null!;
    private bool _isLost;
    private Task<bool> _filling = Task.FromResult(false);

    /// <summary>
    /// Goes on until the publisher has ended the track or left, and returns what the subscribers should hear about that. What was open when its connection ended
    /// stays open, until <see cref="SubgroupJoiner.CutOffHeld"/>.
    /// </summary>
    public async Task<PublishDoneStatus> RunAsync()
    {
        _datagrams = from.ReadDatagrams();
        from.ReadDatagrams(ForwardDatagrams);
        ForwardDatagrams(); // Those that came before.
        bool isBack = publisher is { IsBack: true };
        _filling = isBack ? FillAsync() : _filling;
        List<Task> open = [isBack ? _filling : KeepMissedAsync()];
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
        bool isFilled = subgroup.Header.GroupId == from.Answer.Parameters.LargestObject?.Group && await _filling.ConfigureAwait(false); // It goes on after what was missed.
        JoinedStream stream = findJoiner().Join(subgroup.Header, publisher, isFilled);
        bool isComplete = await CopyAsync(subgroup, async payload =>
        {
            while (!await stream.SendAsync(subgroup.ObjectId, payload, subgroup.Properties, subgroup.Status, from.Dropped).ConfigureAwait(false))
            {
                stream = findJoiner().Join(subgroup.Header with { StartsSubgroup = subgroup.Header.StartsSubgroup && stream.IsEmpty }, publisher);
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

    /// <summary>
    /// Passes on what came in the current group while the track had no publisher. What the subscribers have already comes again, and is left out.
    /// Returns whether nothing is missing then.
    /// </summary>
    private async Task<bool> FillAsync()
    {
        if (from.Missed is not { } coming)
        {
            return false;
        }

        PublishedTrack to = findJoiner().Track;
        await Task.WhenAny(coming, Task.Delay(to.ReorderingTimeout, to.Time, from.Dropped)).ConfigureAwait(false);
        if (!coming.IsCompleted)
        {
            _ = RefuseAsync(coming);
            return false;
        }

        if (await coming.ConfigureAwait(false) is not { } missed)
        {
            return false;
        }

        Dictionary<ulong, JoinedStream> streams = [];
        bool isComplete = await CopyAsync(missed, async payload =>
        {
            if (missed.Header.SubgroupId is { } id) // The others came in datagrams, which can be lost.
            {
                if (!streams.TryGetValue(id, out JoinedStream? stream))
                {
                    streams[id] = stream = findJoiner().Join(missed.Header with { HasProperties = true, StartsSubgroup = true }, publisher); // A later object can have some.
                }

                await stream.SendAsync(missed.ObjectId, payload, missed.Properties, ObjectStatus.Normal, from.Dropped).ConfigureAwait(false);
            }
        }).ConfigureAwait(false);
        foreach (JoinedStream stream in streams.Values)
        {
            stream.Hold();
        }

        return isComplete;
    }

    private static async Task RefuseAsync(Task<SubgroupReader?> coming) => (await coming.ConfigureAwait(false))?.Cancel();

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
