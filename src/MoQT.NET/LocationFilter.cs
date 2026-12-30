namespace MoQT.NET;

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
            throw new SessionException(SessionError.DeltaEncodingOverflow, "A filter ends at a group over 2^64 - 1.");
        }

        return new(type, start, new(start.Group + groups, type == LocationFilterType.Range ? reader.ReadNumber() : 0));
    }
}
