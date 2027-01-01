using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>What a subscriber that joins in the middle of a group has missed of it. Drafts 18, 22 and 23, section "Joining an Ongoing Track".</summary>
/// <param name="track">The track, which may still have the group.</param>
/// <param name="start">Where the subscriber wants to start. The track doesn't have groups before the newest one.</param>
/// <param name="end">The last object that the subscriber has missed.</param>
internal sealed class MissedObjects(PublishedTrack track, Location start, Location end)
{
    public Location End => end;

    /// <summary>
    /// Sends the objects that the track has, and says that it doesn't know the others. Completes when all has arrived, or can't be sent any more.
    /// A subscriber that doesn't take an object within <see cref="PublishedTrack.SubscriberTimeout"/> is cut off, because it keeps the group in memory.
    /// </summary>
    /// <param name="open">Opens the stream, until it's told to give up.</param>
    /// <param name="cancellationToken">Stops it, because nobody wants it any more.</param>
    public async Task SendAsync(Func<CancellationToken, Task<FetchStream>> open, CancellationToken cancellationToken)
    {
        try
        {
            await track.WaitForMissedAsync(end.Group).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        ulong first = start.Group < end.Group ? 0 : start.Object;
        (IReadOnlyList<KeptObject> objects, bool hasEnd) = track.Take(end, first);
        try
        {
            using var limit = new CancellationTokenSource(track.SubscriberTimeout, track.Time);
            using CancellationTokenRegistration cancelling = cancellationToken.UnsafeRegister(static limit => ((CancellationTokenSource)limit!).Cancel(), limit);
            FetchStream stream = await open(limit.Token).ConfigureAwait(false);
            limit.Token.UnsafeRegister(
                _ => stream.Reset(cancellationToken.IsCancellationRequested ? StreamError.Cancelled : StreamError.DeliveryTimeout), null);
            if (start.Group < end.Group)
            {
                stream.AddUnknown(new(end.Group - 1, ulong.MaxValue));
            }

            ulong? last = null;
            foreach (KeptObject next in objects)
            {
                ulong id = next.Item.Id;
                if (id != (last is { } before ? before + 1 : first))
                {
                    stream.AddUnknown(end with { Object = id - 1 });
                }

                last = id;
                await stream.WriteAsync(end.Group, next).ConfigureAwait(false);
                limit.CancelAfter(track.SubscriberTimeout);
            }

            if (last != end.Object)
            {
                stream.AddUnknown(end);
            }
            else if (hasEnd)
            {
                stream.AddEnd();
            }

            await stream.EndAsync().ConfigureAwait(false);
            await stream.Ended.ConfigureAwait(false); // If the session closed before that, the rest would be lost.
        }
        catch (Exception e) when (e is QuicException or OperationCanceledException)
        {
            // Nobody is waiting for it any more, or it was cut off.
        }
        finally
        {
            track.Return(objects);
        }
    }
}
