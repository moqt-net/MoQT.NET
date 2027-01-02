namespace MoQT.NET.Relay;

/// <summary>One publisher's stream of a subgroup that others may send too.</summary>
/// <param name="joiner">What it belongs to. Its lock protects this.</param>
/// <param name="subgroup">What it shares with the others.</param>
/// <param name="header">What its publisher said, without what differs between them.</param>
/// <param name="isInOrder">Whether nothing can be missing before its next object. Otherwise, it starts in the middle.</param>
/// <param name="last">The last object that its publisher has sent before. Null if there is none.</param>
internal sealed class JoinedStream(SubgroupJoiner joiner, SubgroupJoiner.Shared subgroup, SubgroupHeader header, bool isInOrder, ulong? last)
{
    private bool _isInOrder = isInOrder;
    private SubgroupWriter? _own; // For objects that the shared stream can't take any more.
    private ulong? _last = last;

    /// <summary>The object that waits for the other publishers, or has waited.</summary>
    private ulong? _waiting;

    public bool IsEmpty => _last is null;

    public TrackPublisher? Publisher { get; init; }

    /// <summary>Passes on an object if nobody else has. Objects of a subgroup are in order, so one that comes after a gap waits a moment for the others.</summary>
    /// <returns>Whether the track still takes it. Otherwise, it has started over.</returns>
    public async Task<bool> SendAsync(
        ulong objectId, ReadOnlyMemory<byte> payload, ReadOnlyMemory<byte> properties, ObjectStatus status, CancellationToken cancellationToken)
    {
        if (!_isInOrder)
        {
            await WaitForOthersAsync(objectId, cancellationToken).ConfigureAwait(false);
        }

        if ((_own ?? subgroup.Writer) is { } writer)
        {
            await joiner.Track.WaitForRoomAsync(writer, cancellationToken).ConfigureAwait(false);
        }

        lock (joiner.Lock)
        {
            if (joiner.IsOver)
            {
                return false;
            }

            if (FindWriter(objectId) is { } target)
            {
                joiner.Track.Send(target, objectId, payload.Span, properties.Span, status);
            }

            (_last, _isInOrder) = (objectId, true);
            subgroup.Change();
            return true;
        }
    }

    /// <param name="isComplete">Whether the publisher has sent the whole subgroup.</param>
    public void End(bool isComplete)
    {
        lock (joiner.Lock)
        {
            if (_own is not null)
            {
                joiner.Track.End(_own, isComplete);
            }
            else
            {
                Leave(isComplete);
            }
        }
    }

    /// <summary>Ends it, because its publisher was lost or goes on in another stream. If nobody else sends the subgroup, it stays open for the subscribers until then.</summary>
    public void Hold()
    {
        lock (joiner.Lock)
        {
            if (subgroup.Writer is not null && subgroup.Open is [var only] && only == this)
            {
                subgroup.Open.Clear();
                joiner.Hold(subgroup, header, Publisher);
                return;
            }
        }

        End(isComplete: false);
    }

    private void Leave(bool isComplete)
    {
        subgroup.Open.Remove(this);
        bool hasAll = isComplete && (subgroup.Last is { } last ? _last >= last : subgroup.Open is []);
        if (subgroup.Writer is not null && (hasAll || subgroup.Open is []))
        {
            joiner.End(subgroup, header, hasAll);
        }

        subgroup.Change();
    }

    private async Task WaitForOthersAsync(ulong objectId, CancellationToken cancellationToken)
    {
        Task? limit = null;
        while (limit?.IsCompleted != true && FindChange(objectId) is { } change)
        {
            limit ??= Task.Delay(joiner.Track.ReorderingTimeout, joiner.Track.Time, cancellationToken);
            await Task.WhenAny(change, limit).ConfigureAwait(false);
        }

        cancellationToken.ThrowIfCancellationRequested(); // Otherwise, an object of a publisher that was dropped could cut off the others.
    }

    /// <summary>Returns null if it doesn't have to wait: the subscribers have the object, or nobody else can still have an earlier one.</summary>
    private Task? FindChange(ulong objectId)
    {
        lock (joiner.Lock)
        {
            if (_waiting is null)
            {
                _waiting = objectId;
                subgroup.Change();
            }

            return !(objectId <= subgroup.Last) && subgroup.Open.Exists(other => !(other._waiting >= objectId)) ? subgroup.Changed : null;
        }
    }

    /// <summary>Returns null if the subscribers have the object already. From the first new one on, everything goes out, because a stream can't leave out objects.</summary>
    private SubgroupWriter? FindWriter(ulong objectId)
    {
        bool isNew = joiner.Passed.TryAdd(new(header.GroupId, objectId));
        if (_own is not null)
        {
            return _own;
        }

        if (subgroup.Writer is null || objectId <= subgroup.Last)
        {
            if (isNew)
            {
                Leave(isComplete: false);
                _own = joiner.Track.StartSubgroup(header with { StartsSubgroup = false });
            }

            return _own;
        }

        if (!_isInOrder && subgroup.Last is { } last && objectId != last + 1)
        {
            // Objects may be missing in between, and a stream that leaves some out has to be reset.
            joiner.Track.End(subgroup.Writer, isComplete: false);
            subgroup.Writer = joiner.Track.StartSubgroup(header);
        }

        subgroup.Writer.HasObjects |= !_isInOrder || !isNew; // So that it doesn't say that it starts with the first object.
        if (subgroup.Last is null && !isNew)
        {
            return null;
        }

        subgroup.Last = objectId;
        return subgroup.Writer;
    }
}
