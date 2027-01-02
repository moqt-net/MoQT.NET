using System.Collections.Concurrent;
using Microsoft.Extensions.Time.Testing;

namespace MoQT.NET.Tests;

/// <summary>A clock that a test moves. It also tells which times are being waited for, because moving it before that does nothing.</summary>
internal sealed class TestClock : FakeTimeProvider
{
    private readonly ConcurrentQueue<TimeSpan> _started = [];

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new Timer(this, base.CreateTimer(callback, state, dueTime, period));
        _started.Enqueue(dueTime);
        return timer;
    }

    /// <summary>Waits until something has started to wait for this long.</summary>
    public async Task WaitForTimerAsync(TimeSpan dueTime, int count = 1) => await Wait.UntilAsync(() => _started.Count(one => one == dueTime) >= count);

    private sealed class Timer(TestClock clock, ITimer timer) : ITimer
    {
        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            bool isChanged = timer.Change(dueTime, period);
            clock._started.Enqueue(dueTime);
            return isChanged;
        }

        public void Dispose() => timer.Dispose();

        public ValueTask DisposeAsync() => timer.DisposeAsync();
    }
}
