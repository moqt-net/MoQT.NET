namespace MoQT.NET.Tests;

internal static class Allocations
{
    /// <summary>
    /// .NET counts up to 8 KiB too many if another test causes a garbage collection meanwhile, and allocates a little when it sets one of its first timers.
    /// </summary>
    private const long MaxError = 16 << 10;

    /// <summary>Checks that nothing was allocated for each of a thousand objects or so. A few bytes for all of them together don't count.</summary>
    /// <param name="before">What this thread had allocated by then.</param>
    public static void AssertNoneSince(long before) => Assert.InRange(GC.GetAllocatedBytesForCurrentThread() - before, 0, MaxError);
}
