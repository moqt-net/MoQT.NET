namespace MoQT.NET;

/// <summary>
/// Writes the objects of a part of a group, which has a stream of its own. <see cref="GroupWriter.StartSubgroup"/> starts it.
/// It ends with its group, or when you dispose of it. Several threads can use it at once.
/// </summary>
public sealed class SubgroupWriter : IAsyncDisposable
{
    private readonly PublishedTrack _track;

    internal SubgroupWriter(PublishedTrack track, GroupWriter group, ulong id, byte priority) =>
        (_track, Group, Id, Priority) = (track, group, id, priority);

    internal GroupWriter Group { get; }

    /// <summary>0 is the group's own stream.</summary>
    internal ulong Id { get; }

    internal byte Priority { get; }

    /// <summary>What its publisher's stream said, if it's someone else's.</summary>
    internal SubgroupHeader? Original { get; init; }

    /// <summary>Whether it has the last object of the group. With other subgroups, any of them can have it.</summary>
    internal bool EndsGroup => Original?.EndsGroup ?? Group.Others.Count == 0;

    /// <summary>One of someone else's track that came later has a higher one.</summary>
    internal long Arrival { get; set; }

    /// <summary>Whether it has had an object. The track's lock protects this and <see cref="HasEnded"/>.</summary>
    internal bool HasObjects { get; set; }

    internal bool HasEnded { get; set; }

    /// <summary>Sends an object, as <see cref="GroupWriter.WriteAsync"/> does. It gets the next number in the group.</summary>
    /// <param name="payload">The object's bytes.</param>
    /// <param name="cancellationToken">Gives up on waiting. The object isn't sent then.</param>
    public async ValueTask WriteAsync(ReadOnlyMemory<byte> payload, CancellationToken cancellationToken = default)
    {
        await _track.WaitForRoomAsync(cancellationToken).ConfigureAwait(false);
        _track.Send(this, payload.Span);
    }

    /// <summary>Tells the subscribers that they have the whole subgroup. This doesn't wait for the objects to arrive.</summary>
    public ValueTask DisposeAsync()
    {
        _track.End(this);
        return ValueTask.CompletedTask;
    }
}
