namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Object Status".</summary>
internal enum ObjectStatus : ulong
{
    Normal = 0x0,

    /// <summary>The group has no object with this ID or a higher one.</summary>
    EndOfGroup = 0x3,

    /// <summary>The track has no object at this place or after it.</summary>
    EndOfTrack = 0x4,
}
