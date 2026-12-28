namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Location Structure": where an object is in its track.</summary>
internal readonly record struct Location(ulong Group, ulong Object)
{
    public bool IsAtLeast(Location other) => Group > other.Group || (Group == other.Group && Object >= other.Object);
}
