namespace MoQT.NET;

/// <summary>Reads the objects of a subgroup. Drafts 18 and 22, section "Subgroup Header".</summary>
internal sealed class SubgroupReader(TransportReader reader, SubgroupHeader header)
{
    private const int MaxPropertiesLength = 65_536; // A limit of this library. The drafts have none.

    private byte[] _properties = [];
    private int _propertiesLength;
    private bool _isFirst = true;
    private ulong _payloadLeft;

    public SubgroupHeader Header { get; } = header;

    public ulong ObjectId { get; private set; }

    public ObjectStatus Status { get; private set; }

    /// <summary>Keys and values as in a message. They can be used until the next object.</summary>
    public ReadOnlyMemory<byte> Properties => _properties.AsMemory(0, _propertiesLength);

    /// <summary>What the object claims, so check it before making room for the payload.</summary>
    public ulong PayloadLength { get; private set; }

    /// <summary>Goes on to the next object, passing over what's left of the last payload. Returns false at the end of the subgroup.</summary>
    public async ValueTask<bool> ReadAsync()
    {
        await reader.SkipAsync(_payloadLeft).ConfigureAwait(false);
        _payloadLeft = 0;
        if (await reader.ReadNumberAsync().ConfigureAwait(false) is not { } delta)
        {
            return false;
        }

        if (!_isFirst && (ObjectId == ulong.MaxValue || delta > ulong.MaxValue - ObjectId - 1))
        {
            throw new MoqtException(SessionError.ProtocolViolation, "An object ID is over 2^64 - 1.");
        }

        ObjectId = _isFirst ? delta : ObjectId + 1 + delta;
        _isFirst = false;
        if (Header.HasProperties)
        {
            await ReadPropertiesAsync().ConfigureAwait(false);
        }

        PayloadLength = _payloadLeft = await reader.ReadFieldAsync().ConfigureAwait(false);
        Status = PayloadLength > 0 ? ObjectStatus.Normal : (ObjectStatus)await reader.ReadFieldAsync().ConfigureAwait(false);
        if (Status is not (ObjectStatus.Normal or ObjectStatus.EndOfGroup or ObjectStatus.EndOfTrack)
            || (Status != ObjectStatus.Normal && _propertiesLength > 0))
        {
            throw new MoqtException(SessionError.ProtocolViolation, $"An object has the status 0x{Status:x}, which it can't have.");
        }

        return true;
    }

    /// <summary>Waits for a part of the payload and copies it into <paramref name="buffer"/>. Returns 0 at the end of the payload.</summary>
    public async ValueTask<int> ReadPayloadAsync(Memory<byte> buffer)
    {
        if (_payloadLeft == 0)
        {
            return 0;
        }

        int count = await reader.ReadSomeAsync(buffer[..(int)Math.Min((ulong)buffer.Length, _payloadLeft)]).ConfigureAwait(false);
        _payloadLeft -= (ulong)count;
        return count;
    }

    private async ValueTask ReadPropertiesAsync()
    {
        ulong length = await reader.ReadFieldAsync().ConfigureAwait(false);
        if (length > MaxPropertiesLength)
        {
            throw new MoqtException(SessionError.InternalError, $"An object has more than {MaxPropertiesLength} bytes of properties.");
        }

        _propertiesLength = (int)length;
        ReadOnlyMemory<byte> properties = await reader.ReadBytesAsync(_propertiesLength).ConfigureAwait(false);
        new MessageReader(properties.Span).SkipProperties();
        if (_properties.Length < _propertiesLength)
        {
            _properties = new byte[_propertiesLength];
        }

        properties.CopyTo(_properties);
    }
}
