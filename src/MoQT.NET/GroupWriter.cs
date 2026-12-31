namespace MoQT.NET;

/// <summary>Writes the objects of one group of a track. Dispose of it when the group is complete. Several threads can use it at once.</summary>
public sealed class GroupWriter : IAsyncDisposable
{
    private readonly PublishedTrack _track;

    internal GroupWriter(PublishedTrack track, ulong id)
    {
        (_track, Id) = (track, id);
        Main = new(track, this, id: 0, track.Priority);
    }

    /// <summary>A group of someone else's track. Its subgroups come one by one, so each one has a group of its own here, with the same number.</summary>
    internal GroupWriter(PublishedTrack track, SubgroupHeader original)
    {
        (_track, Id) = (track, original.GroupId);
        Main = new(track, this, original.SubgroupId ?? 0, original.Priority ?? track.Priority) { Original = original };
        Order = unchecked((long)(Id ^ (1ul << 63))); // Section "Scheduling Algorithm": groups go by their number. This keeps their order in a signed one.
    }

    internal ulong Id { get; }

    /// <summary>The group's own stream.</summary>
    internal SubgroupWriter Main { get; }

    /// <summary>What <see cref="StartSubgroup"/> has returned. The track's lock protects this, and what follows.</summary>
    internal List<SubgroupWriter> Others { get; } = [];

    /// <summary>A group whose first object was written later has a higher one. An own one only has it once it has an object.</summary>
    internal long? Order { get; set; }

    /// <summary>The number of the next object.</summary>
    internal ulong NextId { get; set; }

    internal bool HasEnded { get; set; }

    /// <summary>
    /// Sends an object to everyone who has subscribed to the track. It's copied, so the memory can be used again when this completes.
    /// If the track is complete, this waits while a subscriber is far behind. If it's live, this never waits.
    /// </summary>
    /// <param name="payload">The object's bytes.</param>
    /// <param name="cancellationToken">Gives up on waiting. The object isn't sent then.</param>
    public ValueTask WriteAsync(ReadOnlyMemory<byte> payload, CancellationToken cancellationToken = default) => Main.WriteAsync(payload, cancellationToken);

    /// <summary>
    /// Starts a part of the group that has a stream of its own, so that it doesn't wait for the rest of the group, and the rest doesn't wait for it.
    /// This has to come before the group's first object.
    /// </summary>
    /// <remarks>
    /// Use it for objects that others don't need, like video frames that can be left out: with a <paramref name="priority"/> of its own, they don't
    /// hold up the more important ones on a slow link, and a live track skips them first. Subscribers can get the objects of a group in another order than they were written in then.
    /// Each subgroup is a stream, and a subscriber only allows so many at a time.
    /// </remarks>
    /// <param name="priority">0 is sent first and 255 last. It also counts against the session's other tracks. Without it, this is <see cref="PublishedTrack.Priority"/>.</param>
    /// <exception cref="InvalidOperationException">The group has an object already.</exception>
    public SubgroupWriter StartSubgroup(byte? priority = null) => _track.StartSubgroup(this, priority);

    /// <summary>Tells the subscribers that they have the whole group, and ends its subgroups. This doesn't wait for the objects to arrive.</summary>
    public ValueTask DisposeAsync()
    {
        _track.End(this);
        return ValueTask.CompletedTask;
    }
}
