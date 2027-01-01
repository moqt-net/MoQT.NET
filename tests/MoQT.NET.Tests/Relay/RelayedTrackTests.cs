using MoQT.NET.Relay;

namespace MoQT.NET.Tests.Relay;

public class RelayedTrackTests
{
    [Fact]
    public void Nobody_can_subscribe_to_it_once_it_is_given_up()
    {
        var clock = new TestClock();
        var options = new RelayOptions { Time = clock };
        var relayed = new RelayedTrack(new(["a"], "b"), options);
        int givenUp = 0;
        Assert.True(relayed.TryEnter());
        relayed.Start(new(relayed.Name), onUnused: () => givenUp++);
        relayed.Leave();

        clock.Advance(options.UnusedTrackTime);

        Assert.Equal(1, givenUp);
        Assert.False(relayed.TryEnter());
    }
}
