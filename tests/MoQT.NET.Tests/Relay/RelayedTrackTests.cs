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

    [Fact]
    public void Nobody_gives_it_up_while_it_waits_for_a_publisher()
    {
        var clock = new TestClock();
        var options = new RelayOptions { Time = clock };
        var relayed = new RelayedTrack(new(["a"], "b"), options);
        TrackPublisher first = new(session: 1, isAskedFor: true), second = new(session: 2, isAskedFor: true);
        int givenUp = 0;
        Assert.True(relayed.TryClaim(first));
        relayed.Start(new(new(relayed.Name), maxRemembered: 1), onUnused: _ => givenUp++);

        relayed.Remove(first, PublishDoneStatus.InternalError, isLost: true);
        clock.Advance(options.UnusedTrackTime);
        Assert.True(relayed.TryJoin(second, largest: null));
        Assert.Equal(0, givenUp);
        clock.Advance(options.UnusedTrackTime);

        Assert.Equal(1, givenUp);
        relayed.Remove(second, PublishDoneStatus.InternalError, isLost: true);
        Assert.True(relayed.WaitForPublisherAsync().IsCompleted); // It doesn't wait any more.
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

        Assert.Null(relayed.Remove(first, status, isLost: true));
        Assert.True(relayed.WaitForPublisherAsync().IsCompleted); // The other one is still there.
        Assert.Equal(!isMalformed, relayed.TryJoin(first));
        relayed.Remove(first, status);
        Assert.Equal(status, relayed.Remove(second, PublishDoneStatus.TrackEnded, isLost: isMalformed));
        Assert.True(relayed.WaitForPublisherAsync().IsCompleted);
        Assert.False(relayed.TryJoin(first));
    }

    [Theory]
    [InlineData(10, 10, true, null, true)]
    [InlineData(10, 9, true, null, false)] // It can just be slower than the one that has left.
    [InlineData(0, 10, true, null, false)]
    [InlineData(10, 10, false, null, false)]
    [InlineData(10, 10, true, 4, true)]
    [InlineData(10, 10, true, 5, false)] // Another one goes on with it.
    public async Task It_starts_over_if_all_are_behind_one_that_has_left(int returnSeconds, int silentSeconds, bool hasLeft, int? largestOfThird, bool isExpected)
    {
        var clock = new TestClock();
        var relayed = new RelayedTrack(new(["a"], "b"), new() { Time = clock, PublisherReturnTime = TimeSpan.FromSeconds(returnSeconds) });
        TrackPublisher[] publishers = [.. Enumerable.Range(1, 5).Select(session => new TrackPublisher(session, isAskedFor: false))];
        TrackPublisher first = publishers[0], second = publishers[1], third = publishers[2];
        Assert.True(relayed.TryClaim(first));
        SubgroupJoiner before = new(new(relayed.Name, [], largest: new(5, 0)), maxRemembered: 1), after = new(new(relayed.Name), maxRemembered: 1);
        relayed.Start(before);
        Assert.All(publishers[1..], one => Assert.True(relayed.TryJoin(one, one == third && largestOfThird is { } group ? new((ulong)group, 0) : null)));
        relayed.Hear(third, new(0, 0), () => after); // An older one doesn't change what it has had.
        clock.Advance(TimeSpan.FromSeconds(1));
        first.LastHeard = clock.GetTimestamp();
        Assert.All(hasLeft ? [publishers[3], first, publishers[4]] : publishers[3..], one => relayed.Remove(one, PublishDoneStatus.InternalError));
        clock.Advance(TimeSpan.FromSeconds(silentSeconds));

        Assert.Equal(isExpected ? before : null, relayed.Hear(second, new(1, 0), () => after));
        Assert.Equal(isExpected ? after : before, relayed.Joiner);
        Assert.Equal(relayed.Joiner!.Track, await relayed.Track);
        Assert.Null(relayed.Hear(second, new(1, 1), () => after));
    }

    [Fact]
    public void A_session_is_asked_once_at_a_time_and_nobody_has_it_after_the_last_answer()
    {
        var relayed = new RelayedTrack(new(["a"], "b"), new());

        Assert.True(relayed.TryAsk(session: 1));
        Assert.False(relayed.TryAsk(session: 1));
        Assert.False(relayed.EndAsking(session: 1)); // There can be others that are still to be asked.
        Assert.True(relayed.TryAsk(session: 1));
        Assert.True(relayed.TryAsk(session: 2));
        Assert.False(relayed.EndAsking(RelayedTrack.Others));
        Assert.False(relayed.EndAsking(session: 1));
        Assert.True(relayed.EndAsking(session: 2));
    }

    [Fact]
    public void Who_publishes_it_isnt_asked_but_can_still_offer_it()
    {
        var relayed = new RelayedTrack(new(["a"], "b"), new());

        Assert.True(relayed.TryClaim(new(session: 1, isAskedFor: true)));

        Assert.False(relayed.TryAsk(session: 1));
        Assert.False(relayed.TryJoin(new(session: 1, isAskedFor: true)));
        Assert.True(relayed.TryJoin(new(session: 1, isAskedFor: false)));
    }

    [Fact]
    public void Publishers_that_make_room_dont_count_while_they_stop()
    {
        var clock = new TestClock();
        var relayed = new RelayedTrack(new(["a"], "b"), new() { Time = clock, MaxPublishersPerTrack = 2 });
        TrackPublisher[] publishers = [.. Enumerable.Range(1, 4).Select(session => new TrackPublisher(session, isAskedFor: false))];
        Assert.True(relayed.TryClaim(publishers[0]));
        Assert.Null(relayed.ReplaceSilent());
        clock.Advance(TimeSpan.FromSeconds(1));
        publishers[0].LastHeard = clock.GetTimestamp(); // Those that come later have sent nothing, but they are new.

        TrackPublisher?[] replaced = [.. publishers[1..].Select(publisher =>
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            Assert.True(relayed.TryJoin(publisher));
            return relayed.ReplaceSilent();
        })];

        Assert.Equal([null, publishers[0], publishers[1]], replaced);
        Assert.Null(relayed.ReplaceSilent());
    }
}
