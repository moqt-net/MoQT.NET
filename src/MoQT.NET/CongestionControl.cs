namespace MoQT.NET;

/// <summary>How a sender finds out what the network can carry. It only matters for the side that sends, and each side chooses for itself.</summary>
public enum CongestionControl
{
    /// <summary>
    /// Takes each lost packet for a sign of too much data, and then sends much less. This is the usual one, and the steadier of the two on links that lose almost nothing.
    /// </summary>
    Cubic = 0,

    /// <summary>
    /// Goes by how fast data arrives, and hardly by lost packets. This suits video over links that lose about 1 in 100 or more,
    /// where Cubic can fall far behind. Without losses, a few objects arrive later than with Cubic.
    /// If a router on the way has only a small buffer, it sends far more than fits, gets slower than Cubic, and leaves other traffic very little.
    /// Microsoft calls it a preview in MsQuic, so it can still change.
    /// </summary>
    Bbr = 1,
}
