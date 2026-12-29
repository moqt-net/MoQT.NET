using System.Runtime.CompilerServices;

namespace MoQT.NET;

/// <summary>Checks the times that an application chooses.</summary>
internal static class TimeLimit
{
    /// <summary>Throws unless it's at least a millisecond and no longer than a timer takes, which is about 24 days.</summary>
    public static void ThrowIfOutOfRange(TimeSpan value, bool canBeZero = false, bool canBeInfinite = false, [CallerArgumentExpression(nameof(value))] string? name = null)
    {
        if (!canBeInfinite || value != Timeout.InfiniteTimeSpan)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.FromMilliseconds(canBeZero ? 0 : 1), name);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, TimeSpan.FromMilliseconds(int.MaxValue), name);
        }
    }
}
