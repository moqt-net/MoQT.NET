using System.Runtime.CompilerServices;

namespace MoQT.NET;

/// <summary>Writes the objects of a subgroup to a stream of its own. Drafts 18 and 22, section "Subgroup Header".</summary>
internal sealed class SubgroupWriter
{
    /// <summary>A longer payload is written in parts of this length, so that it shows how far the other side is.</summary>
    public const int MaxPartLength = 64 << 10;

    private const int MaxCopiedLength = 16 << 10; // Up to here, copying a payload behind its fields is faster than handing it over by itself.
    private const int MaxBatchLength = 64 << 10; // Objects are collected up to here. Each hand-over wakes a thread of MsQuic's, which costs more than copying them.
    private const int MaxWriteLength = MaxPartLength + MaxCopiedLength; // A subscriber has to take each write in time, so what's collected can't make one much longer than a part.

    private readonly ITransportStream _stream;
    private readonly bool _hasProperties;
    private readonly Action<int>? _onPartSent;
    private readonly MessageWriter _fields = new();
    private ulong? _lastId;
    private int _copied; // Bytes of payloads that wait in the fields.

    public SubgroupWriter(ITransportStream stream, SubgroupHeader header, Action<int>? onPartSent = null)
    {
        _stream = stream;
        _onPartSent = onPartSent;
        _hasProperties = header.HasProperties;
        header.Write(_fields); // It goes out with the first object.
    }

    /// <summary>Whether there are objects that only leave with the next one, with <see cref="FlushAsync"/> or at the end.</summary>
    public bool HasUnsent { get; private set; }

    /// <summary>How long a payload can be that still leaves in a single write, with what waits for it.</summary>
    public int Room => Math.Clamp(MaxWriteLength - _fields.Written.Length, 0, MaxPartLength);

    /// <summary>Sends an object. Its payload and properties have to stay as they are until this completes.</summary>
    /// <param name="objectId">Higher than the last one.</param>
    /// <param name="payload">Only a normal object can have one.</param>
    /// <param name="status">What the object says about its group or track.</param>
    /// <param name="properties">Keys and values as in a message. Only a normal object can have them, and only if the header says so.</param>
    /// <param name="moreFollows">Whether another call comes at once, so that small objects can leave together. Each write can become a packet of its own.</param>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask WriteAsync(
        ulong objectId, ReadOnlyMemory<byte> payload, ObjectStatus status = ObjectStatus.Normal, ReadOnlyMemory<byte> properties = default, bool moreFollows = false)
    {
        if ((status != ObjectStatus.Normal && !(payload.IsEmpty && properties.IsEmpty)) || (!_hasProperties && !properties.IsEmpty))
        {
            throw new ArgumentException("This object can't have a payload or properties.");
        }

        _fields.WriteNumber(_lastId is { } last ? checked(objectId - last - 1) : objectId);
        _lastId = objectId;
        if (_hasProperties)
        {
            _fields.WriteBytes(properties.Span);
        }

        _fields.WriteNumber((ulong)payload.Length);
        if (payload.IsEmpty)
        {
            _fields.WriteNumber((ulong)status);
        }

        bool isCopied = payload.Length <= MaxCopiedLength || (moreFollows && _fields.Written.Length + payload.Length <= MaxBatchLength);
        if (isCopied)
        {
            _fields.WriteRaw(payload.Span);
            _copied += payload.Length;
            payload = default;
        }

        HasUnsent = isCopied && moreFollows && _fields.Written.Length < MaxBatchLength;
        if (HasUnsent)
        {
            return;
        }

        int length = Math.Min(payload.Length, Room);
        await FlushAsync(payload[..length]).ConfigureAwait(false); // The fields would be a packet of their own otherwise.
        for (payload = payload[length..]; !payload.IsEmpty; payload = payload[length..])
        {
            length = Math.Min(payload.Length, MaxPartLength);
            await _stream.WriteAsync(payload[..length], endStream: false).ConfigureAwait(false);
            _onPartSent?.Invoke(length);
        }
    }

    /// <summary>Sends the objects that wait for the next one.</summary>
    /// <param name="payload">The first part of the next one's payload, if it isn't copied.</param>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask FlushAsync(ReadOnlyMemory<byte> payload = default)
    {
        HasUnsent = false;
        await _fields.SendAsync(_stream, more: payload).ConfigureAwait(false);
        int sent = _copied + payload.Length;
        if (sent > 0)
        {
            _copied = 0;
            _onPartSent?.Invoke(sent);
        }
    }

    /// <summary>Ends the stream, which tells the other side that it has every object of the subgroup.</summary>
    public async ValueTask EndAsync() => await _fields.SendAsync(_stream, endStream: true).ConfigureAwait(false);
}
