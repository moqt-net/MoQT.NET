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
        Assert.True(relayed.TryClaim(new(session: 1, isAskedFor: true)));
        relayed.Start(new(new(relayed.Name), maxRemembered: 1), onUnused: _ => givenUp++);
        relayed.Leave();

        clock.Advance(options.UnusedTrackTime);

        Assert.Equal(1, givenUp);
        Assert.False(relayed.TryEnter());
        Assert.False(relayed.TryJoin(new(session: 2, isAskedFor: false)));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Others_can_publish_it_until_its_last_publisher_has_left_or_one_breaks_a_rule(bool isMalformed)
    {
        PublishDoneStatus status = isMalformed ? PublishDoneStatus.MalformedTrack : PublishDoneStatus.TrackEnded;
        var relayed = new RelayedTrack(new(["a"], "b"), new());
        TrackPublisher first = new(session: 1, isAskedFor: false), second = new(session: 2, isAskedFor: false);
        Assert.True(relayed.TryClaim(first));
        Assert.True(relayed.TryJoin(second));

        Assert.Null(relayed.Remove(first, status));
        Assert.Equal(!isMalformed, relayed.TryJoin(first));
        relayed.Remove(first, status);
        Assert.Equal(status, relayed.Remove(second, PublishDoneStatus.TrackEnded));
        Assert.False(relayed.TryJoin(first));
    }
}
