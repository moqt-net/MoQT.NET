namespace MoQT.NET;

/// <summary>Writes older objects to a stream of their own. Drafts 18, 22 and 23, section "Fetch Header".</summary>
internal sealed class FetchStream
{
    public const ulong HeaderType = 0x5;

    private const ulong SubgroupField = 0x03;
    private const ulong ObjectBit = 0x04;
    private const ulong GroupBit = 0x08;
    private const ulong PriorityBit = 0x10;
    private const ulong PropertiesBit = 0x20;
    private const ulong DatagramBit = 0x40;
    private const ulong EndOfGroup = 0x80;
    private const ulong EndOfTrack = 0x81;
    private const ulong EndOfUnknownRange = 0x10C;

    private readonly ITransportStream _stream;
    private readonly bool _hasEnds;
    private readonly MessageWriter _fields = new();
    private Location? _last; // Of an object or a range.
    private bool _isAfterObject;

    /// <param name="stream">Where they go.</param>
    /// <param name="requestId">The request that they answer.</param>
    /// <param name="draft">The draft whose format to write.</param>
    public FetchStream(ITransportStream stream, ulong requestId, MoqtDraft draft)
    {
        (_stream, _hasEnds) = (stream, draft.HasEndsInFetch);
        _fields.WriteNumber(HeaderType); // It goes out with the first object.
        _fields.WriteNumber(requestId);
    }

    /// <summary>Completes when the other side has everything, or when the stream was cut off.</summary>
    public Task Ended => _stream.WritingEnded;

    /// <summary>Sends the next object. Its memory has to stay as it is until this completes. What only says that the group ends becomes a mark, if the draft has one.</summary>
    /// <param name="group">The object's group. The oldest goes first.</param>
    /// <param name="next">The object, with a higher number than the last one of its group.</param>
    public async ValueTask WriteAsync(ulong group, KeptObject next)
    {
        QueuedObject item = next.Item;
        if (item.Status != ObjectStatus.Normal)
        {
            if (_last?.Group == group)
            {
                AddEnd(item.Status);
            }

            return;
        }

        ulong? skipped = _last is { } last && last.Group == group ? checked(item.Id - last.Object - 1) : null;
        _fields.WriteNumber(PriorityBit
            | (next.SubgroupId switch { null => DatagramBit, 0 => 0, _ => SubgroupField })
            | (skipped is null ? GroupBit : 0)
            | (skipped == 0 ? 0 : ObjectBit)
            | (item.Properties.IsEmpty ? 0 : PropertiesBit));
        if (skipped is null)
        {
            _fields.WriteNumber(_last is { } earlier ? checked(group - earlier.Group - 1) : group);
        }

        if (next.SubgroupId is { } subgroup and not 0)
        {
            _fields.WriteNumber(subgroup);
        }

        if (skipped != 0)
        {
            _fields.WriteNumber(skipped is not { } count ? item.Id : _hasEnds ? count - 1 : count + 1);
        }

        _fields.WriteByte(next.Priority);
        if (!item.Properties.IsEmpty)
        {
            _fields.WriteBytes(item.Properties.Span);
        }

        _fields.WriteNumber((ulong)item.Payload.Length);
        (_last, _isAfterObject) = (new(group, item.Id), true);
        await _fields.SendAsync(_stream, more: item.Payload).ConfigureAwait(false);
    }

    /// <summary>Says that the last object ends its group, or even the track. This does nothing if the draft can't say so, or if it's said already.</summary>
    public void AddEnd(ObjectStatus status = ObjectStatus.EndOfGroup)
    {
        if (_hasEnds && _isAfterObject)
        {
            _fields.WriteNumber(status == ObjectStatus.EndOfTrack ? EndOfTrack : EndOfGroup);
            (_last, _isAfterObject) = (_last!.Value with { Object = ulong.MaxValue }, false);
        }
    }

    /// <summary>Says that this side doesn't know what there is between the last object and a place, which is included. It's sent with what follows.</summary>
    /// <remarks>
    /// Drafts 18 and 22 only say that both numbers "are present", and we read that as absolute ones: a delta couldn't name the same group.
    /// In all drafts, an object after this counts from it, even if it's the first one.
    /// </remarks>
    public void AddUnknown(Location end)
    {
        Location? from = _hasEnds ? _last : null;
        _fields.WriteNumber(EndOfUnknownRange);
        _fields.WriteNumber(checked(end.Group - (from?.Group ?? 0)));
        _fields.WriteNumber(from is { } last && last.Group == end.Group ? checked(end.Object - last.Object - 1) : end.Object);
        (_last, _isAfterObject) = (end, false);
    }

    /// <summary>Sends what still waits for the next object.</summary>
    public async ValueTask FlushAsync() => await _fields.SendAsync(_stream).ConfigureAwait(false);

    /// <summary>Cuts off the stream. A write that still waits fails then.</summary>
    public void Reset(StreamError error) => _stream.Reset((ulong)error);

    /// <summary>Ends the stream, which tells the other side that there is nothing else in the range.</summary>
    public async ValueTask EndAsync() => await _fields.SendAsync(_stream, endStream: true).ConfigureAwait(false);
}
