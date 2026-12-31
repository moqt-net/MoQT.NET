using System.Buffers;
using System.Threading.Channels;

namespace MoQT.NET.Relay;

/// <summary>Passes on a track from its publisher to everyone who has subscribed, as it is.</summary>
internal sealed class TrackForwarder(Subscription from, PublishedTrack to)
{
    private const int MinBufferSize = 4096;

    private ChannelReader<ObjectDatagram> _datagrams = null!;

    /// <summary>Goes on until the publisher has ended the track or left, and returns what the subscribers should hear about that.</summary>
    public async Task<PublishDoneStatus> RunAsync()
    {
        _datagrams = from.ReadDatagrams();
        from.ReadDatagrams(ForwardDatagrams);
        ForwardDatagrams(); // Those that came before.
        List<Task> open = [];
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
            to.TrySend(datagram);
            from.Return(datagram);
        }
    }

    private async Task ForwardAsync(SubgroupReader subgroup)
    {
        SubgroupWriter writer = to.StartSubgroup(subgroup.Header);
        byte[] buffer = [];
        bool isComplete = false;
        try
        {
            while (await subgroup.ReadAnyAsync().ConfigureAwait(false))
            {
                if (subgroup.PayloadLength > (ulong)from.MaxObjectSize)
                {
                    subgroup.Cancel();
                    return;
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

                await to.WaitForRoomAsync(writer, from.Dropped).ConfigureAwait(false);
                to.Send(writer, subgroup.ObjectId, buffer.AsSpan(0, size), subgroup.Properties.Span, subgroup.Status);
            }

            isComplete = true;
        }
        catch (Exception e) when (e is MoqtException or OperationCanceledException)
        {
            // The publisher gave it up or has left, or it broke a rule.
        }
        finally
        {
            to.End(writer, isComplete);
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
