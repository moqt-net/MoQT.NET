namespace MoQT.NET;

/// <summary>The objects from one place in a track to another. Both are included.</summary>
internal readonly record struct LocationRange(Location Start, Location End)
{
    public static LocationRange From(Location start) => new(start, new(ulong.MaxValue, ulong.MaxValue));

    public bool StartsAfter(Location location) => !location.IsAtLeast(Start);

    public bool EndsBefore(Location location) => !End.IsAtLeast(location);
}
