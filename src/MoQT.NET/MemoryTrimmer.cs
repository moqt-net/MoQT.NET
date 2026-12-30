namespace MoQT.NET;

/// <summary>
/// The timing behind <see cref="MoqtMemory"/>: it hands memory back on a schedule while sessions are open,
/// and once, rate-limited, after each one ends. It never calls back on the thread that ended a session,
/// so the giveback stays off the threads that carry data.
/// </summary>
internal sealed class MemoryTrimmer(
    TimeProvider time, Func<bool> enabled, Func<TimeSpan> cooldown, Func<TimeSpan> interval, Action? trim) : IDisposable
{
    private readonly Lock _gate = new();
    private int _open;
    private ITimer? _periodic; // Runs only while a session is open.
    private ITimer? _afterEnd; // One at a time, so a run of endings can't start a wait over and over.

    public void SessionStarted()
    {
        if (trim is null)
        {
            return;
        }

        lock (_gate)
        {
            if (++_open == 1 && enabled())
            {
                _periodic = time.CreateTimer(_ => Trim(), null, interval(), interval());
            }
        }
    }

    public void SessionEnded()
    {
        if (trim is null)
        {
            return;
        }

        lock (_gate)
        {
            if (_open == 0)
            {
                return;
            }

            if (--_open == 0)
            {
                _periodic?.Dispose();
                _periodic = null;
            }

            // A giveback that's already pending will land after this ending too, so it covers it without pushing the wait back.
            if (enabled() && _afterEnd is null)
            {
                _afterEnd = time.CreateTimer(_ => OnAfterEnd(), null, cooldown(), Timeout.InfiniteTimeSpan);
            }
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _periodic?.Dispose();
            _periodic = null;
            _afterEnd?.Dispose();
            _afterEnd = null;
        }
    }

    private void OnAfterEnd()
    {
        lock (_gate)
        {
            _afterEnd?.Dispose();
            _afterEnd = null;
        }

        Trim();
    }

    private void Trim()
    {
        if (enabled())
        {
            trim!(); // On a timer thread, never one that carries data, because it can take a while.
        }
    }
}
