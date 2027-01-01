namespace MoQT.NET;

/// <summary>Where a subscriber starts in a track that already goes on.</summary>
public enum TrackStart
{
    /// <summary>With whatever comes next, which can be in the middle of a group.</summary>
    NextObject,

    /// <summary>
    /// With the first object of the current group, so that what comes can be understood at once, like a video from its last key frame.
    /// If the publisher doesn't have that any more, it starts with the next group. A <see cref="PublishedTrack"/> only has it with a
    /// <see cref="PublishedTrack.MaxNewestGroupSize"/>, and a relay may not have it either.
    /// </summary>
    CurrentGroup,
}
