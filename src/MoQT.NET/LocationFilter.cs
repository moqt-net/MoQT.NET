namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Location Structure": where an object is in its track.</summary>
internal readonly record struct Location(ulong Group, ulong Object);

/// <summary>The types of draft 22, section "LOCATION FILTER Parameter".</summary>
internal enum LocationFilterType : ulong
{
    /// <summary>Everything.</summary>
    None = 0,

    /// <summary>From a group counted back from the next one: 0 is the next group, 1 the current one.</summary>
    RelativeStart = 1,

    /// <summary>From an object.</summary>
    Start = 2,

    /// <summary>From an object to the end of a group.</summary>
    GroupRange = 3,

    /// <summary>From an object to another one, which is included.</summary>
    Range = 4,

    /// <summary>From the object after the latest one.</summary>
    NextObject = 5,
}

/// <summary>Which objects of a track a subscriber wants. Only the parts that the type calls for are used.</summary>
internal readonly record struct LocationFilter(LocationFilterType Type, Location Start = default, Location End = default)
{
    // The place of a type in its draft's list is its number in messages. Draft 18, section "Subscription Filters", has no 0.
    private static readonly LocationFilterType?[] s_draft18 =
        [null, LocationFilterType.RelativeStart, LocationFilterType.NextObject, LocationFilterType.Start, LocationFilterType.GroupRange];

    private static readonly LocationFilterType?[] s_draft22 = [.. Enum.GetValues<LocationFilterType>()];

    /// <summary>Fails if the draft has no such filter.</summary>
    public void Write(MessageWriter writer, MoqtDraft draft)
    {
        bool isDraft18 = draft == MoqtDraft.Draft18;
        int type = Array.IndexOf(isDraft18 ? s_draft18 : s_draft22, Type);
        if (type < 0 || (isDraft18 && Type == LocationFilterType.RelativeStart && Start.Group != 0))
        {
            throw new NotSupportedException($"{draft} has no filter like {this}.");
        }

        int count = CountFields(Type, isDraft18);
        ulong groups = count > 2 ? checked(End.Group - Start.Group) : 0;
        ReadOnlySpan<ulong> fields = [(ulong)type, Start.Group, Start.Object, groups, End.Object];
        fields = fields[..(1 + count)];
        if (isDraft18)
        {
            int length = 0;
            foreach (ulong field in fields)
            {
                length += VariableInteger.GetLength(field);
            }

            writer.WriteNumber((ulong)length);
        }

        foreach (ulong field in fields)
        {
            writer.WriteNumber(field);
        }
    }

    public static LocationFilter Read(ref MessageReader reader, MoqtDraft draft)
    {
        if (draft == MoqtDraft.Draft22)
        {
            return ReadFields(ref reader, s_draft22);
        }

        var value = new MessageReader(reader.ReadBytes());
        LocationFilter filter = ReadFields(ref value, s_draft18);
        return value.IsAtEnd ? filter : throw new MoqtException(SessionError.ProtocolViolation, "A filter is longer than its fields.");
    }

    private static LocationFilter ReadFields(ref MessageReader reader, LocationFilterType?[] types)
    {
        ulong number = reader.ReadNumber();
        if (number >= (ulong)types.Length || types[number] is not { } type)
        {
            throw new MoqtException(SessionError.ProtocolViolation, $"A filter has the unknown type {number}.");
        }

        Span<ulong> fields = stackalloc ulong[4];
        int count = CountFields(type, types == s_draft18);
        for (int i = 0; i < count; i++)
        {
            fields[i] = reader.ReadNumber();
        }

        if (fields[2] > ulong.MaxValue - fields[0])
        {
            throw new MoqtException(SessionError.ProtocolViolation, "A filter ends at a group over 2^64 - 1.");
        }

        return new(type, new(fields[0], fields[1]), count > 2 ? new(fields[0] + fields[2], fields[3]) : default);
    }

    private static int CountFields(LocationFilterType type, bool isDraft18) => type switch
    {
        LocationFilterType.RelativeStart => isDraft18 ? 0 : 1, // Draft 18 can only name the next group.
        LocationFilterType.Start => 2,
        LocationFilterType.GroupRange => 3,
        LocationFilterType.Range => 4,
        _ => 0,
    };
}
