using Microsoft.Extensions.Time.Testing;

namespace MoQT.NET.Tests;

public sealed class MemoryTrimmerTests
{
    private readonly FakeTimeProvider _time = new();
    private int _givebacks;
    private bool _on = true;
    private TimeSpan _cooldown = TimeSpan.FromSeconds(5);
    private TimeSpan _interval = TimeSpan.FromSeconds(30);

    private int Givebacks => Volatile.Read(ref _givebacks);

    private MemoryTrimmer Make(Action? give = null) => new(
        _time, () => _on, () => _cooldown, () => _interval, give ?? (() => Interlocked.Increment(ref _givebacks)));

    [Fact]
    public void Memory_goes_back_after_a_session_ends()
    {
        using MemoryTrimmer trimmer = Make();
        trimmer.SessionStarted();
        trimmer.SessionEnded();
        _time.Advance(_cooldown);

        Assert.Equal(1, Givebacks);
    }

    [Fact]
    public void Memory_goes_back_again_and_again_while_a_session_is_open()
    {
        using MemoryTrimmer trimmer = Make();
        trimmer.SessionStarted();

        _time.Advance(_interval);
        Assert.Equal(1, Givebacks);

        _time.Advance(_interval);
        Assert.Equal(2, Givebacks);
    }

    [Fact]
    public void A_run_of_endings_gives_memory_back_once_per_cooldown_without_starting_the_wait_over()
    {
        using MemoryTrimmer trimmer = Make();
        trimmer.SessionStarted();
        trimmer.SessionStarted();
        trimmer.SessionStarted();

        trimmer.SessionEnded(); // This ending's giveback comes one cooldown later.
        _time.Advance(_cooldown);
        Assert.Equal(1, Givebacks);

        trimmer.SessionEnded(); // Due one cooldown from now.
        _time.Advance(TimeSpan.FromSeconds(2));
        trimmer.SessionEnded(); // Covered by the one already due, so it doesn't push it back.
        _time.Advance(TimeSpan.FromSeconds(2));
        Assert.Equal(1, Givebacks); // The wait wasn't started over, so nothing yet.

        _time.Advance(TimeSpan.FromSeconds(1)); // A cooldown after the first of the two endings.
        Assert.Equal(2, Givebacks);
    }

    [Fact]
    public void No_timer_is_left_running_once_every_session_has_ended()
    {
        using MemoryTrimmer trimmer = Make();
        trimmer.SessionStarted();

        _time.Advance(_interval);
        trimmer.SessionEnded();
        _time.Advance(_cooldown);
        Assert.Equal(2, Givebacks);

        _time.Advance(TimeSpan.FromHours(1)); // Nothing is open, so nothing more happens.
        Assert.Equal(2, Givebacks);
    }

    [Fact]
    public void Nothing_happens_when_it_is_turned_off()
    {
        _on = false;
        using MemoryTrimmer trimmer = Make();
        trimmer.SessionStarted();
        trimmer.SessionEnded();

        _time.Advance(TimeSpan.FromHours(1));
        Assert.Equal(0, Givebacks);
    }

    [Fact]
    public void Nothing_happens_where_the_system_call_is_missing()
    {
        using var trimmer = new MemoryTrimmer(_time, () => _on, () => _cooldown, () => _interval, trim: null);
        trimmer.SessionStarted();
        trimmer.SessionEnded();

        _time.Advance(TimeSpan.FromHours(1)); // No call, and no error.
        Assert.Equal(0, Givebacks);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void A_cooldown_that_isnt_a_real_length_is_refused(int seconds) =>
        Assert.Throws<ArgumentOutOfRangeException>(() => MoqtMemory.CooldownAfterSessionEnds = TimeSpan.FromSeconds(seconds));

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void An_interval_that_isnt_a_real_length_is_refused(int seconds) =>
        Assert.Throws<ArgumentOutOfRangeException>(() => MoqtMemory.IntervalWhileSessionsOpen = TimeSpan.FromSeconds(seconds));
}
