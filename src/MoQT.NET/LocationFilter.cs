namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Location Structure": where an object is in its track.</summary>
internal readonly record struct Location(ulong Group, ulong Object);

/// <summary>The objects from one place in a track to another. Both are included.</summary>
internal readonly record struct LocationRange(Location Start, Location End)
{
    public static LocationRange From(Location start) => new(start, new(ulong.MaxValue, ulong.MaxValue));

    public bool StartsAfter(Location location) => IsBefore(location, Start);

    public bool EndsBefore(Location location) => IsBefore(End, location);

    private static bool IsBefore(Location one, Location other) =>
        one.Group < other.Group || (one.Group == other.Group && one.Object < other.Object);
}

/// <summary>Numbered as in draft 22, section "LOCATION FILTER Parameter".</summary>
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
    /// <summary>Works out which objects pass, given the largest one that the track has had.</summary>
    public LocationRange Resolve(Location? largest)
    {
        ulong nextGroup = largest is { } last ? Next(last.Group) : 0;
        return Type switch
        {
            LocationFilterType.RelativeStart => LocationRange.From(new(nextGroup - Math.Min(nextGroup, Start.Group), 0)),
            LocationFilterType.NextObject => LocationRange.From(largest is { } newest ? newest with { Object = Next(newest.Object) } : default),
            LocationFilterType.Start => LocationRange.From(Start),
            LocationFilterType.GroupRange => new(Start, new(End.Group, ulong.MaxValue)),
            LocationFilterType.Range => new(Start, End),
            _ => LocationRange.From(default),
        };
    }

    private static ulong Next(ulong number) => Math.Max(number, unchecked(number + 1));

    /// <summary>Writes the fields that come after the type in every draft: the start, then the end as a number of groups and an object.</summary>
    public void WriteFields(MessageWriter writer)
    {
        if (Type is LocationFilterType.Start or LocationFilterType.GroupRange or LocationFilterType.Range)
        {
            writer.WriteNumber(Start.Group);
            writer.WriteNumber(Start.Object);
        }

        if (Type is LocationFilterType.GroupRange or LocationFilterType.Range)
        {
            writer.WriteNumber(checked(End.Group - Start.Group));
        }

        if (Type == LocationFilterType.Range)
        {
            writer.WriteNumber(End.Object);
        }
    }

    public static LocationFilter ReadFields(ref MessageReader reader, LocationFilterType type)
    {
        if (type is LocationFilterType.None or LocationFilterType.NextObject)
        {
            return new(type);
        }

        var start = new Location(reader.ReadNumber(), reader.ReadNumber());
        if (type == LocationFilterType.Start)
        {
            return new(type, start);
        }

        ulong groups = reader.ReadNumber();
        if (groups > ulong.MaxValue - start.Group)
        {
            throw new MoqtException(SessionError.ProtocolViolation, "A filter ends at a group over 2^64 - 1.");
        }

        return new(type, start, new(start.Group + groups, type == LocationFilterType.Range ? reader.ReadNumber() : 0));
    }
}
