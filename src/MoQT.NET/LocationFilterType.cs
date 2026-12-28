namespace MoQT.NET;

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
