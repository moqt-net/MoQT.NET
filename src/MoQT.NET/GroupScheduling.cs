namespace MoQT.NET;

/// <summary>What is sent first when several groups of a track wait for a subscriber.</summary>
public enum GroupScheduling
{
    /// <summary>
    /// A group is only sent while none that was started before it has anything waiting. That's what the drafts recommend.
    /// </summary>
    /// <remarks>
    /// An application that uses <see cref="SubscribedTrack.ReadSubgroupsAsync"/> has to read its groups in order or side by side, or cancel those that it doesn't want.
    /// If it leaves one unread that has more than a stream can hold, the ones after it don't arrive. Reading the objects of a track isn't affected.
    /// </remarks>
    OldestFirst = 0,

    /// <summary>
    /// All groups are sent at the same time, so none waits for another one. An application can read them in any order.
    /// </summary>
    /// <remarks>
    /// Groups that are written faster than they arrive take each other's room. Over long distances, a track with large groups can then get very slow or even stop.
    /// </remarks>
    SideBySide = 1,
}
