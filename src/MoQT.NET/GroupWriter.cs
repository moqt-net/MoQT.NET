namespace MoQT.NET;

/// <summary>Writes the objects of one group of a track. Dispose of it when the group is complete. Several threads can use it at once.</summary>
public sealed class GroupWriter : IAsyncDisposable
{
    private readonly PublishedTrack _track;

    internal GroupWriter(PublishedTrack track, ulong id) => (_track, Id) = (track, id);

    internal ulong Id { get; }

    /// <summary>The number of the next object. The track's lock protects this and <see cref="HasEnded"/>.</summary>
    internal ulong NextId { get; set; }

    internal bool HasEnded { get; set; }

    /// <summary>
    /// Sends an object to everyone who has subscribed to the track. It's copied, so the memory can be used again when this completes.
    /// If the track is complete, this waits while a subscriber is far behind. If it's live, this never waits.
    /// </summary>
    /// <param name="payload">The object's bytes.</param>
    /// <param name="cancellationToken">Gives up on waiting. The object isn't sent then.</param>
    public async ValueTask WriteAsync(ReadOnlyMemory<byte> payload, CancellationToken cancellationToken = default)
    {
        await _track.WaitForRoomAsync(cancellationToken).ConfigureAwait(false);
        _track.Send(this, payload.Span);
    }

    /// <summary>Tells the subscribers that they have the whole group. This doesn't wait for the objects to arrive.</summary>
    public ValueTask DisposeAsync()
    {
        _track.End(this);
        return ValueTask.CompletedTask;
    }
}
