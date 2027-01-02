namespace MoQT.NET.Relay;

/// <summary>One publisher's stream of a subgroup that others may send too.</summary>
/// <param name="joiner">What it belongs to. Its lock protects this.</param>
/// <param name="subgroup">What it shares with the others.</param>
/// <param name="header">What its publisher said, without what differs between them.</param>
/// <param name="startsSubgroup">Whether its first object is the subgroup's first one. Otherwise, it starts in the middle.</param>
internal sealed class JoinedStream(SubgroupJoiner joiner, SubgroupJoiner.Shared subgroup, SubgroupHeader header, bool startsSubgroup)
{
    private bool _isInOrder = startsSubgroup; // Whether nothing can be missing before its next object.
    private SubgroupWriter? _own; // For objects that the shared stream can't take any more.
    private ulong? _last;

    /// <summary>Passes on an object if nobody else has.</summary>
    public async Task SendAsync(
        ulong objectId, ReadOnlyMemory<byte> payload, ReadOnlyMemory<byte> properties, ObjectStatus status, CancellationToken cancellationToken)
    {
        if ((_own ?? subgroup.Writer) is { } writer)
        {
            await joiner.Track.WaitForRoomAsync(writer, cancellationToken).ConfigureAwait(false);
        }

        lock (joiner.Lock)
        {
            if (FindWriter(objectId) is { } target)
            {
                joiner.Track.Send(target, objectId, payload.Span, properties.Span, status);
            }

            (_last, _isInOrder) = (objectId, true);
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

    private void Leave(bool isComplete)
    {
        subgroup.Open--;
        bool hasAll = isComplete && (subgroup.Last is { } last ? _last >= last : subgroup.Open == 0);
        if (subgroup.Writer is not null && (hasAll || subgroup.Open == 0))
        {
            joiner.End(subgroup, header, hasAll);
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

        if (!_isInOrder && subgroup.Last is not null)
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
