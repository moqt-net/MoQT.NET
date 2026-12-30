using System.Runtime.InteropServices;

namespace MoQT.NET;

/// <summary>
/// Gives unused memory back to the operating system, while sessions are open and after each one ends.
/// This acts on the whole process, not one session, and works only on Linux with the GNU C library; anywhere else it does nothing.
/// </summary>
/// <remarks>These are process-wide: set them once, before the first session.</remarks>
public static partial class MoqtMemory
{
    private static TimeSpan s_cooldownAfterSessionEnds = TimeSpan.FromSeconds(5);
    private static TimeSpan s_intervalWhileSessionsOpen = TimeSpan.FromSeconds(30);

    /// <summary>Whether unused memory is given back to the operating system. On by default.</summary>
    public static bool ReturnsToSystem { get; set; } = true;

    /// <summary>The shortest time between two givebacks that follow a session ending. Five seconds by default.</summary>
    /// <exception cref="ArgumentOutOfRangeException">The value isn't between a millisecond and about 24 days.</exception>
    public static TimeSpan CooldownAfterSessionEnds
    {
        get => s_cooldownAfterSessionEnds;
        set { TimeLimit.ThrowIfOutOfRange(value); s_cooldownAfterSessionEnds = value; }
    }

    /// <summary>How often memory is given back while any session is open. Thirty seconds by default.</summary>
    /// <exception cref="ArgumentOutOfRangeException">The value isn't between a millisecond and about 24 days.</exception>
    public static TimeSpan IntervalWhileSessionsOpen
    {
        get => s_intervalWhileSessionsOpen;
        set { TimeLimit.ThrowIfOutOfRange(value); s_intervalWhileSessionsOpen = value; }
    }

    // Found once: false off Linux, and false without glibc's libc.so.6, which musl doesn't have and which carries malloc_trim.
    // The bare name "libc" only resolves through the libc.so linker script in a -dev package, so name the runtime library itself.
    private static readonly bool s_canTrim = OperatingSystem.IsLinux()
        && NativeLibrary.TryLoad("libc.so.6", typeof(MoqtMemory).Assembly, null, out nint handle)
        && NativeLibrary.TryGetExport(handle, "malloc_trim", out _);

    private static readonly MemoryTrimmer s_trimmer = new(
        TimeProvider.System,
        () => ReturnsToSystem,
        () => CooldownAfterSessionEnds,
        () => IntervalWhileSessionsOpen,
        s_canTrim ? static () => MallocTrim((nuint)0) : null);

    internal static void SessionStarted() => s_trimmer.SessionStarted();

    internal static void SessionEnded() => s_trimmer.SessionEnded();

    [LibraryImport("libc.so.6", EntryPoint = "malloc_trim")]
    private static partial int MallocTrim(nuint pad);
}
