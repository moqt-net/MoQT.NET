namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Subgroup Header": the start of a stream of objects from one group.</summary>
/// <param name="TrackAlias">The publisher's number for the track.</param>
/// <param name="GroupId">The group that the objects are in.</param>
/// <param name="SubgroupId">The part of the group that this stream carries. Null if it's named after its first object.</param>
/// <param name="Priority">Null for the track's default.</param>
/// <param name="HasProperties">Whether each object has a field for properties.</param>
/// <param name="EndsGroup">Whether the last object of the stream is the last one of the group.</param>
/// <param name="StartsSubgroup">Whether the first object of the stream is the first one of the subgroup.</param>
internal readonly record struct SubgroupHeader(
    ulong TrackAlias, ulong GroupId, ulong? SubgroupId, byte? Priority, bool HasProperties, bool EndsGroup, bool StartsSubgroup)
{
    private const ulong PropertiesBit = 0x01;
    private const ulong SubgroupMode = 0x06;
    private const ulong FirstObjectMode = 0x02;
    private const ulong FieldMode = 0x04;
    private const ulong EndOfGroupBit = 0x08;
    private const ulong SubgroupBit = 0x10;
    private const ulong DefaultPriorityBit = 0x20;
    private const ulong FirstObjectBit = 0x40;
    private const ulong KnownBits = PropertiesBit | SubgroupMode | EndOfGroupBit | SubgroupBit | DefaultPriorityBit | FirstObjectBit;

    /// <summary>Whether a stream that starts with this type is a subgroup.</summary>
    public static bool IsType(ulong type) => (type & ~KnownBits) == 0 && (type & SubgroupBit) != 0 && (type & SubgroupMode) != SubgroupMode;

    /// <summary>Reads the rest of the header, after its type.</summary>
    public static async ValueTask<SubgroupHeader> ReadAsync(TransportReader reader, ulong type)
    {
        reader.HasObjects = true;
        ulong alias = await reader.ReadFieldAsync().ConfigureAwait(false);
        ulong group = await reader.ReadFieldAsync().ConfigureAwait(false);
        ulong? subgroup = (type & SubgroupMode) switch
        {
            0 => 0,
            FirstObjectMode => null,
            _ => await reader.ReadFieldAsync().ConfigureAwait(false),
        };
        byte? priority = (type & DefaultPriorityBit) != 0 ? null : (await reader.ReadBytesAsync(1).ConfigureAwait(false)).Span[0];
        return new(alias, group, subgroup, priority, (type & PropertiesBit) != 0, (type & EndOfGroupBit) != 0, (type & FirstObjectBit) != 0);
    }

    public void Write(MessageWriter writer)
    {
        ulong type = SubgroupBit
            | (HasProperties ? PropertiesBit : 0)
            | (SubgroupId switch { null => FirstObjectMode, 0 => 0, _ => FieldMode })
            | (EndsGroup ? EndOfGroupBit : 0)
            | (Priority is null ? DefaultPriorityBit : 0)
            | (StartsSubgroup ? FirstObjectBit : 0);
        writer.WriteNumber(type);
        writer.WriteNumber(TrackAlias);
        writer.WriteNumber(GroupId);
        if (SubgroupId is { } subgroup and not 0)
        {
            writer.WriteNumber(subgroup);
        }

        if (Priority is { } priority)
        {
            writer.WriteByte(priority);
        }
    }
}
