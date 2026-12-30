namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Object Datagram": an object in a datagram of its own, which can get lost.</summary>
/// <param name="TrackAlias">The publisher's number for the track.</param>
/// <param name="GroupId">The group that the object is in.</param>
/// <param name="ObjectId">Its place in the group.</param>
/// <param name="Priority">Null for the track's default.</param>
/// <param name="Payload">Only a normal object can have one.</param>
/// <param name="Status">What the object says about its group or track.</param>
/// <param name="Properties">Keys and values as in a message. Only a normal object can have them.</param>
/// <param name="EndsGroup">Whether it's the last object of the group. Only a normal object can say so.</param>
internal readonly record struct ObjectDatagram(
    ulong TrackAlias,
    ulong GroupId,
    ulong ObjectId,
    byte? Priority,
    ReadOnlyMemory<byte> Payload,
    ObjectStatus Status = ObjectStatus.Normal,
    ReadOnlyMemory<byte> Properties = default,
    bool EndsGroup = false)
{
    private const ulong PropertiesBit = 0x01;
    private const ulong EndOfGroupBit = 0x02;
    private const ulong ZeroObjectIdBit = 0x04;
    private const ulong DefaultPriorityBit = 0x08;
    private const ulong StatusBit = 0x20;
    private const ulong KnownBits = PropertiesBit | EndOfGroupBit | ZeroObjectIdBit | DefaultPriorityBit | StatusBit;
    private const ulong PaddingType = 0x132B3E29;

    /// <summary>Reads a datagram without copying its payload and properties. Returns null if it's only padding.</summary>
    public static ObjectDatagram? Read(ReadOnlyMemory<byte> datagram)
    {
        var reader = new MessageReader(datagram.Span, SessionError.MalformedObject);
        ulong type = reader.ReadNumber();
        if (type == PaddingType)
        {
            return null;
        }

        if ((type & ~KnownBits) != 0 || (type & (StatusBit | EndOfGroupBit)) == (StatusBit | EndOfGroupBit))
        {
            throw new SessionException(SessionError.InvalidStreamHeader, $"A datagram has the unknown type 0x{type:x}.");
        }

        ulong alias = reader.ReadNumber();
        ulong group = reader.ReadNumber();
        ulong id = (type & ZeroObjectIdBit) != 0 ? 0 : reader.ReadNumber();
        byte? priority = (type & DefaultPriorityBit) != 0 ? null : reader.ReadByte(byte.MinValue, byte.MaxValue);
        int propertiesLength = (type & PropertiesBit) != 0 ? reader.ReadBytes().Length : 0;
        ReadOnlyMemory<byte> properties = datagram[..^reader.Length][^propertiesLength..];
        ObjectStatus status = (type & StatusBit) != 0 ? (ObjectStatus)reader.ReadNumber() : ObjectStatus.Normal;
        ReadOnlyMemory<byte> payload = datagram[^reader.Length..];
        bool isEnd = status is ObjectStatus.EndOfGroup or ObjectStatus.EndOfTrack;
        if (isEnd ? (type & PropertiesBit) != 0 : status != ObjectStatus.Normal)
        {
            throw new SessionException(SessionError.InvalidObjectStatus, $"A datagram has the status 0x{status:x}, which it can't have.");
        }

        if (((type & PropertiesBit) != 0 && properties.IsEmpty) || ((type & StatusBit) != 0 && !payload.IsEmpty))
        {
            throw new SessionException(SessionError.MalformedObject, "A datagram has no properties, though it says so, or a payload after its status.");
        }

        return new(alias, group, id, priority, payload, status, properties, (type & EndOfGroupBit) != 0);
    }

    public void Write(MessageWriter writer)
    {
        if (Status != ObjectStatus.Normal && (EndsGroup || !(Payload.IsEmpty && Properties.IsEmpty)))
        {
            throw new ArgumentException("Only a normal object can have a payload or properties, or end its group.");
        }

        // Section "Object Status": "Zero-length objects explicitly encode the Normal status". That can't be done for one that ends its group.
        bool hasStatus = Payload.IsEmpty && !EndsGroup;
        ulong type = (Properties.IsEmpty ? 0 : PropertiesBit)
            | (EndsGroup ? EndOfGroupBit : 0)
            | (ObjectId == 0 ? ZeroObjectIdBit : 0)
            | (Priority is null ? DefaultPriorityBit : 0)
            | (hasStatus ? StatusBit : 0);
        writer.WriteNumber(type);
        writer.WriteNumber(TrackAlias);
        writer.WriteNumber(GroupId);
        if (ObjectId != 0)
        {
            writer.WriteNumber(ObjectId);
        }

        if (Priority is { } priority)
        {
            writer.WriteByte(priority);
        }

        if (!Properties.IsEmpty)
        {
            writer.WriteBytes(Properties.Span);
        }

        if (hasStatus)
        {
            writer.WriteNumber((ulong)Status);
        }

        writer.WriteRaw(Payload.Span);
    }
}
