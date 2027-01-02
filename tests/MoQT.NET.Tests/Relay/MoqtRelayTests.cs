using Microsoft.Extensions.Logging;
using MoQT.NET.Quic;
using MoQT.NET.Relay;
using MoQT.NET.Tests.Quic;

namespace MoQT.NET.Tests.Relay;

// Drafts 18, 22 and 23, section "Relays". Each client has an in-memory connection to the same relay.
public sealed class MoqtRelayTests : IDisposable
{
    private static readonly TrackName s_name = new(["room", "anna"], "video");

    private readonly TestLog _log = new(wanted: "");
    private readonly List<string> _heard = [];
    private InMemoryConnection _lastConnection = null!;
    private readonly CancellationTokenSource _stopping = new();
    private readonly List<Task> _serving = [];
    private readonly Rules _rules = new();
    private MoqtRelay _relay;

    public MoqtRelayTests() => _relay = CreateRelay(new());

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    private static RelayPass Everything => new("one") { Publish = [[]], Subscribe = [[]] };

    public void Dispose()
    {
        _log.Dispose();
        _stopping.Dispose();
    }

    // The drafts don't have to be the same on both sides.
    [Theory]
    [InlineData(18, 23)]
    [InlineData(23, 18)]
    [InlineData(22, 22)]
    public async Task Everyone_who_subscribes_gets_what_one_session_publishes(int publisherDraft, int subscriberDraft)
    {
        MoqtSession publisher = await ConnectAsync(Everything, publisherDraft);
        MoqtSession[] subscribers = [await ConnectAsync(Everything, subscriberDraft), await ConnectAsync(Everything, subscriberDraft)];
        var track = new PublishedTrack(s_name) { Priority = 7 };
        await publisher.PublishAsync(track, Cancel);
        SubscribedTrack[] subscribed = [await SubscribeAsync(subscribers[0]), await SubscribeAsync(subscribers[1])];

        ulong id;
        await using (GroupWriter group = track.StartGroup())
        {
            id = group.Id;
            SubgroupWriter extra = group.StartSubgroup(priority: 200);
            await group.WriteAsync(new byte[] { 1 }, Cancel);
            await extra.WriteAsync(new byte[] { 2 }, Cancel);
            await group.WriteAsync(new byte[200_000], Cancel);
        }

        await track.DisposeAsync();

        foreach (SubscribedTrack one in subscribed)
        {
            MoqtObject[] objects = await one.Select(item => item with { Payload = item.Payload.ToArray() }).OrderBy(item => item.Id).ToArrayAsync(Cancel); // It ends without an error.
            Assert.Equal([(id, 0ul, 0ul, 1), (id, 1ul, 1ul, 1), (id, 2ul, 0ul, 200_000)], objects.Select(item => (item.Group, item.Id, item.Subgroup, item.Payload.Length)));
            Assert.Equal(7, one.Subscription.Answer.Properties[1]); // DEFAULT_PUBLISHER_PRIORITY
        }
    }

    [Fact]
    public async Task Datagrams_go_through_as_well()
    {
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        var track = new PublishedTrack(s_name);
        await publisher.PublishAsync(track, Cancel);
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);
        await WaitForLogAsync("subscribed to"); // Before that, a datagram can get lost.

        track.TrySendDatagram(new byte[] { 5 });

        Assert.Equal([5], (await subscribed.FirstAsync(Cancel)).Payload.ToArray());
    }

    // Section "Multiple Publishers": "The Relay SHOULD attempt to deduplicate Objects before forwarding, subject to implementation constraints."
    [Theory]
    [InlineData(null, "1/0 2/0 3/0")]
    [InlineData(1, "1/0 2/0 1/0 3/0")]
    public async Task An_object_goes_through_once_as_long_as_its_remembered(int? maxRanges, string expected)
    {
        _relay = CreateRelay(maxRanges is { } max ? new() { MaxRememberedRanges = max } : new());
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        Publication publication = await publisher.PublishAsync(s_name, new(), [], Cancel);
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);
        await WaitForLogAsync("subscribed to");

        Assert.All([1ul, 2ul, 1ul, 3ul], group => publication.TrySend(new(TrackAlias: 0, group, ObjectId: 0, Priority: null, new byte[] { 1 })));

        string[] passed = await subscribed.Select(item => $"{item.Group}/{item.Id}").Take(expected.Split(' ').Length).ToArrayAsync(Cancel);
        Assert.Equal(expected, string.Join(' ', passed));
    }

    [Theory]
    [InlineData(null)]
    [InlineData(0)]
    public async Task A_subscriber_can_join_in_the_middle_of_a_group(int? maxSize)
    {
        _relay = CreateRelay(maxSize is { } size ? new() { MaxNewestGroupSize = size } : new());
        MoqtSession publisher = await ConnectAsync(Everything), early = await ConnectAsync(Everything), late = await ConnectAsync(Everything);
        var track = new PublishedTrack(s_name);
        await publisher.PublishAsync(track, Cancel);
        SubscribedTrack subscribed = await SubscribeAsync(early);
        await using GroupWriter group = track.StartGroup();
        await group.WriteAsync(new byte[] { 5 }, Cancel);
        await subscribed.FirstAsync(Cancel); // From here on, the relay has it.

        Task<MoqtObject> first = (await late.SubscribeAsync(s_name, TrackStart.CurrentGroup, cancellationToken: Cancel)).FirstAsync(Cancel).AsTask();
        if (maxSize is null)
        {
            Assert.Equal([5], (await first).Payload.ToArray());
            return;
        }

        await using GroupWriter next = track.StartGroup();
        await next.WriteAsync(new byte[] { 6 }, Cancel);
        Assert.Equal([6], (await first).Payload.ToArray());
    }

    [Fact]
    public void Groups_wait_a_second_for_an_earlier_one_by_default()
    {
        Assert.Equal(TimeSpan.FromSeconds(1), new RelayOptions().ReorderingTimeout);
        Assert.Throws<ArgumentOutOfRangeException>(() => new RelayOptions { ReorderingTimeout = TimeSpan.FromTicks(-1) });
    }

    // A lost packet can hold up one stream and not the next. The relay hears of both streams then, because QUIC opens them in order.
    [Theory]
    [InlineData(60, true, "1/1 2/0")]
    [InlineData(60, false, "1/0 2/0")]
    [InlineData(0, false, "2/0 1/0")]
    public async Task Groups_keep_their_order_if_one_is_held_up_on_its_way(int seconds, bool joinsInTheMiddle, string expected)
    {
        _relay = CreateRelay(new() { ReorderingTimeout = TimeSpan.FromSeconds(seconds) });
        (InMemoryConnection publisher, InMemoryConnection server) = InMemoryConnection.CreatePair();
        Task<MoqtSession> connecting = MoqtSession.StartAsync(publisher, isServer: false, new(), Cancel);
        await ServeAsync(server, Everything);
        await (await connecting).PublishAsync(s_name, new(), [], Cancel);
        MoqtSession session = await ConnectAsync(Everything);
        SubscribedTrack live = await session.SubscribeAsync(s_name, Delivery.Live(TimeSpan.FromMinutes(1)), Cancel);
        await using IAsyncEnumerator<SubgroupReader> parts = live.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        ITransportStream first = await publisher.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        await WriteAsync(first, "700101" + (joinsInTheMiddle ? "0001aa" : ""), isLast: false); // The header of group 1.
        if (joinsInTheMiddle)
        {
            await parts.MoveNextAsync();
        }

        int count = 0;
        SubscribedTrack complete = await SubscribeAsync(await ConnectAsync(Everything));
        Task<string[]> reading = complete.Take(2).Select(item =>
        {
            count++;
            return $"{item.Group}/{item.Id}";
        }).ToArrayAsync(Cancel).AsTask();
        await WriteAsync(await publisher.OpenStreamAsync(bidirectional: false, priority: 0, Cancel), "700102" + "0001aa");
        await parts.MoveNextAsync(); // It overtakes the other one there.
        Assert.Equal(2ul, parts.Current.Group);
        await Wait.UntilAsync(() => count > 0 || seconds != 0);
        await WriteAsync(first, "0001aa");

        Assert.Equal(expected, string.Join(' ', await reading));

        static async Task WriteAsync(ITransportStream stream, string bytes, bool isLast = true) => await stream.WriteAsync(Convert.FromHexString(bytes), isLast);
    }

    // Draft 23, section "Subscriber Interactions": a relay "retrieves any missing objects upstream using a SUBSCRIBE with FILL_PARAMETERS or FETCHes".
    [Theory]
    [InlineData(18, 23, 1 << 20, false)]
    [InlineData(22, 18, 1 << 20, false)]
    [InlineData(23, 22, 1 << 20, false)]
    [InlineData(18, 22, 0, false)]
    [InlineData(23, 23, 0, false)]
    [InlineData(18, 23, 1 << 20, true)]
    [InlineData(22, 18, 1 << 20, true)]
    [InlineData(23, 22, 1 << 20, true)]
    [InlineData(18, 22, 0, true)]
    [InlineData(23, 23, 0, true)]
    public async Task The_first_subscriber_can_join_in_the_middle_of_a_group_too(int publisherDraft, int subscriberDraft, int maxKept, bool isOffered)
    {
        MoqtSession publisher = await ConnectAsync(Everything, publisherDraft), ben = await ConnectAsync(Everything, subscriberDraft), cleo = await ConnectAsync(Everything, subscriberDraft);
        var track = new PublishedTrack(s_name) { MaxNewestGroupSize = maxKept };
        GroupWriter group = track.StartGroup();
        SubgroupWriter extra = group.StartSubgroup(priority: 200);
        await group.WriteAsync(new byte[] { 0 }, Cancel);
        await extra.WriteAsync(new byte[] { 1 }, Cancel);
        await (isOffered ? publisher.PublishAsync(track, Cancel) : publisher.AnnounceAsync(["room"], Cancel));

        Task<SubscribedTrack> whole = ben.SubscribeAsync(s_name, TrackStart.CurrentGroup, cancellationToken: Cancel), rest = SubscribeAsync(cleo);
        if (!isOffered)
        {
            await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(track);
        }

        await using IAsyncEnumerator<MoqtObject> objects = (await whole).GetAsyncEnumerator(Cancel), others = (await rest).GetAsyncEnumerator(Cancel);
        Assert.Equal(maxKept > 0 ? [0, 1] : [], await ReadAsync(objects, maxKept > 0 ? 2 : 0));
        await group.WriteAsync(new byte[] { 2 }, Cancel);
        Assert.Equal([2], await ReadAsync(others, 1)); // Nobody else has to do without the rest of the group.
        await group.DisposeAsync();
        await using GroupWriter next = track.StartGroup();
        await next.WriteAsync(new byte[] { 3 }, Cancel);

        Assert.Equal(maxKept > 0 ? [2, 3] : [3], await ReadAsync(objects, maxKept > 0 ? 2 : 1));

        static async Task<List<int>> ReadAsync(IAsyncEnumerator<MoqtObject> from, int count)
        {
            var read = new List<int>();
            while (read.Count < count && await from.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(4), Cancel)) // Less than any timeout here.
            {
                read.Add(from.Current.Payload.Span[0]);
            }

            return read;
        }
    }

    [Fact]
    public async Task A_relay_that_keeps_nothing_asks_for_nothing_older()
    {
        _relay = CreateRelay(new() { MaxNewestGroupSize = 0 });
        MoqtSession publisher = await ConnectAsync(Everything);
        await publisher.AnnounceAsync(["room"], Cancel);

        _ = SubscribeAsync(await ConnectAsync(Everything));

        Assert.Null((await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).Message.Parameters.Fill);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_relay_that_needs_nothing_older_only_accepts_an_offer(bool isFirst)
    {
        _relay = CreateRelay(new() { MaxNewestGroupSize = isFirst ? 0 : 1000 });
        await (await ConnectAsync(Everything)).PublishAsync(new(new(["a"], isFirst ? "other" : "b")), Cancel);
        await WaitForLogAsync("publishes");
        (InMemoryConnection publisher, InMemoryConnection server) = InMemoryConnection.CreatePair(draft: 22);
        await (await publisher.OpenStreamAsync(bidirectional: false, priority: 0, Cancel)).WriteAsync(Convert.FromHexString("af000000"), endStream: false);
        await ServeAsync(server, Everything);
        ITransportStream offer = await publisher.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);

        await offer.WriteAsync(Convert.FromHexString("1d000b" + "00" + "010161" + "0162" + "07" + "01" + "090501"), endStream: false); // Object 1 of group 5 is the largest.
        await WaitForLogAsync("publishes");
        await offer.WriteAsync(Convert.FromHexString("0b0003" + "020000"), endStream: true); // PUBLISH_DONE

        byte[] bytes = new byte[100];
        int length = 0;
        while (await offer.ReadAsync(bytes.AsMemory(length)) is > 0 and int count)
        {
            length += count;
        }

        Assert.Equal("070001" + "00", Convert.ToHexStringLower(bytes.AsSpan(0, length)));
    }

    // Section "Publisher Interactions": it "MUST verify that publishers are authorized", and section "Subscriber Interactions" says the same about subscribers.
    [Fact]
    public async Task Rules_say_who_can_publish_and_subscribe_to_what()
    {
        MoqtSession anna = await ConnectAsync(new("one") { Publish = [["room", "anna"]] });
        MoqtSession ben = await ConnectAsync(new("one") { Publish = [["room", "ben"]], Subscribe = [["room"]] });
        await anna.PublishAsync(new(s_name), Cancel);

        Assert.Equal(RequestError.Unauthorized, await GetErrorAsync(ben.PublishAsync(new(new(["room", "anna"], "sound")), Cancel)));
        Assert.Equal(RequestError.Unauthorized, await GetErrorAsync(ben.PublishAsync(new(new(["room", "benjamin"], "sound")), Cancel)));
        Assert.Equal(RequestError.Unauthorized, await GetErrorAsync(anna.SubscribeAsync(s_name, cancellationToken: Cancel)));
        Assert.Equal(RequestError.Unauthorized, await GetErrorAsync(ben.SubscribeAsync(new(["other"], "sound"), cancellationToken: Cancel)));
        Assert.Equal(RequestError.DoesNotExist, await GetErrorAsync(ben.SubscribeAsync(new(["room", "anna"], "sound"), cancellationToken: Cancel)));
        await SubscribeAsync(ben);
    }

    [Fact]
    public async Task Sessions_only_meet_others_with_the_same_scope()
    {
        MoqtSession here = await ConnectAsync(Everything), there = await ConnectAsync(new("two") { Publish = [[]], Subscribe = [[]] });
        await here.PublishAsync(new(s_name), Cancel);

        Assert.Equal(RequestError.DoesNotExist, await GetErrorAsync(there.SubscribeAsync(s_name, cancellationToken: Cancel)));
        await there.PublishAsync(new(s_name), Cancel);
    }

    // Section "Publishing Namespaces": "The namespace remains published until all of them are withdrawn."
    [Theory]
    [InlineData(18, 23)]
    [InlineData(23, 22)]
    public async Task A_namespace_can_be_found_while_any_session_announces_it(int publisherDraft, int subscriberDraft)
    {
        _relay = CreateRelay(new() { Time = new TestClock() });
        MoqtSession anna = await ConnectAsync(Everything, publisherDraft), twin = await ConnectAsync(Everything, publisherDraft);
        await using IAsyncEnumerator<string> found = Find(await ConnectAsync(Everything, subscriberDraft), "room");
        Announcement first = await anna.AnnounceAsync(["room", "anna"], Cancel);
        Assert.Equal("+room/anna", await NextAsync(found));
        await twin.AnnounceAsync(["room", "anna"], Cancel);

        first.Dispose();
        Announcement other = await anna.AnnounceAsync(["room", "other"], Cancel);
        Assert.Equal("+room/other", await NextAsync(found)); // And not the end of the one before.

        await twin.DisposeAsync(); // Which withdraws it too.
        Assert.Equal("-room/anna", await NextAsync(found));
        other.Dispose();
        Assert.Equal("-room/other", await NextAsync(found));
    }

    // Section "Namespace Subscription Authorization": "The publisher MUST ensure the subscriber is authorized to perform a namespace subscription."
    [Fact]
    public async Task Nobody_finds_a_namespace_that_its_rules_or_scope_keep_away()
    {
        MoqtSession publisher = await ConnectAsync(Everything), elsewhere = await ConnectAsync(new("two") { Publish = [[]], Subscribe = [[]] });
        foreach (string[] name in (string[][])[["secret"], ["room"], ["room", "anna"], ["room", "ben"]])
        {
            await publisher.AnnounceAsync(name, Cancel);
        }

        await elsewhere.AnnounceAsync(["room", "anna", "elsewhere"], Cancel);
        MoqtSession guest = await ConnectAsync(new("one") { Subscribe = [["room", "anna"]] }, draft: 23); // Which can search twice at once.
        await using IAsyncEnumerator<string> found = Find(guest);

        string?[] names = [await NextAsync(found), await NextAsync(found)];
        Assert.Equal(["+room", "+room/anna"], names.Order()); // There can be tracks for it in the whole room too.
        await publisher.AnnounceAsync(["room", "anna", "last"], Cancel);
        Assert.Equal("+room/anna/last", await NextAsync(found));

        Assert.Equal(RequestError.Unauthorized, await GetErrorAsync(NextAsync(Find(guest, "room", "ben"))));
        Assert.Equal(RequestError.Unauthorized, await GetErrorAsync(guest.AnnounceAsync(["room", "anna"], Cancel)));
    }

    [Fact]
    public async Task A_scope_starts_empty_after_everyone_has_left()
    {
        MoqtSession publisher = await ConnectAsync(Everything);
        await publisher.AnnounceAsync(["old"], Cancel);
        await publisher.DisposeAsync();
        await Task.WhenAll(_serving);
        Assert.Equal(0, _relay.ScopeCount);

        MoqtSession next = await ConnectAsync(Everything);
        await next.AnnounceAsync(["new"], Cancel);

        Assert.Equal("+new", await NextAsync(Find(next)));
    }

    [Fact]
    public async Task A_session_has_to_be_accepted_for_a_relay()
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair();
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel);
        MoqtSession accepted = await MoqtSession.StartAsync(server, isServer: true, new(), Cancel, new() { AcceptsOffers = true });

        await Assert.ThrowsAsync<InvalidOperationException>(() => _relay.ServeAsync(accepted, Cancel));
        await connecting;
    }

    // Section "Publisher Interactions": the relay sends "a SUBSCRIBE request to each publisher that has published the subscription's namespace or prefix thereof".
    // Section "Subscriber Interactions": "Subscription aggregation allows relays to make only a single upstream subscription for the Track."
    [Theory]
    [InlineData(18, 23)]
    [InlineData(23, 22)]
    [InlineData(22, 18)]
    public async Task A_track_is_asked_for_once_for_everyone(int publisherDraft, int subscriberDraft)
    {
        MoqtSession publisher = await ConnectAsync(Everything, publisherDraft), ben = await ConnectAsync(Everything, subscriberDraft), cleo = await ConnectAsync(Everything, subscriberDraft);
        await publisher.AnnounceAsync(["room"], Cancel);
        var track = new PublishedTrack(s_name) { Priority = 7 };
        track.TrySendDatagram(new byte[] { 0 }); // Too early for them, but they hear of it.

        Task<SubscribedTrack> first = SubscribeAsync(ben), second = SubscribeAsync(cleo);
        SubscribeRequest request = await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        Assert.Equal(s_name, request.Track);
        Assert.False(first.IsCompleted || second.IsCompleted);
        await request.AcceptAsync(track);
        SubscribedTrack[] subscribed = await Task.WhenAll(first, second);
        await using (GroupWriter group = track.StartGroup())
        {
            await group.WriteAsync(new byte[] { 1, 2 }, Cancel);
        }

        foreach (SubscribedTrack one in subscribed)
        {
            Assert.Equal([1, 2], (await one.FirstAsync(Cancel)).Payload.ToArray());
            Assert.Equal(7, one.Subscription.Answer.Properties[1]); // DEFAULT_PUBLISHER_PRIORITY
            Assert.NotNull(one.Subscription.Answer.Parameters.LargestObject); // Section "Subscriber Interactions": the relay has to pass it on.
        }

        Assert.Single(ReadLog().Split('\n'), line => line.Contains("is asked for", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_track_is_taken_until_nobody_has_wanted_it_for_a_while()
    {
        var clock = new TestClock();
        var grace = TimeSpan.FromSeconds(7);
        _relay = CreateRelay(new() { Time = clock, UnusedTrackTime = grace });
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        await publisher.AnnounceAsync(["room"], Cancel);
        var track = new PublishedTrack(s_name);
        Task<SubscribedTrack> first = SubscribeAsync(subscriber);
        await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(track);
        await (await first).DisposeAsync();
        await clock.WaitForTimerAsync(grace);

        SubscribedTrack back = await SubscribeAsync(subscriber);
        clock.Advance(grace);
        await using (GroupWriter group = track.StartGroup())
        {
            await group.WriteAsync(new byte[] { 5 }, Cancel);
        }

        Assert.Equal([5], (await back.FirstAsync(Cancel)).Payload.ToArray());

        await back.DisposeAsync();
        await Wait.UntilAsync(() =>
        {
            clock.Advance(grace); // Until the relay has heard of it too.
            return !track.HasSubscribers;
        });
        Task<SubscribedTrack> again = SubscribeAsync(subscriber);
        await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(track);
        await again;
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(100 << 20, true)]
    public async Task A_subscriber_that_takes_too_little_loses_the_track(int minBytes, bool isReading)
    {
        var clock = new TestClock();
        _relay = CreateRelay(new() { Time = clock, MaxSubscriberBuffer = 1_000_000, SubscriberTimeout = TimeSpan.FromSeconds(3), MinSubscriberBytes = minBytes });
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        var track = new PublishedTrack(s_name);
        await publisher.PublishAsync(track, Cancel);
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);
        GroupWriter group = track.StartGroup();
        for (int i = 0; i < 30; i++)
        {
            await group.WriteAsync(new byte[100_000], Cancel); // More than the relay keeps.
        }

        await clock.WaitForTimerAsync(TimeSpan.FromSeconds(3)); // The subscriber holds up the track from here on.
        await using IAsyncEnumerator<MoqtObject> objects = subscribed.GetAsyncEnumerator(Cancel);
        await Assert.ThrowsAnyAsync<MoqtException>(async () =>
        {
            while (isReading ? await objects.MoveNextAsync() : !subscribed.Subscription.Done.IsCompleted)
            {
                clock.Advance(TimeSpan.FromSeconds(1)); // With the default, one object in each second is enough.
                await Task.Yield();
            }

            await objects.MoveNextAsync();
        });

        Assert.Equal(PublishDoneStatus.TooFarBehind, (await subscribed.Subscription.Done.WaitAsync(Cancel))?.Status);
    }

    [Fact]
    public async Task An_offered_track_stays_without_subscribers()
    {
        var clock = new TestClock();
        _relay = CreateRelay(new() { Time = clock });
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        await publisher.PublishAsync(new(s_name), Cancel);
        await (await SubscribeAsync(subscriber)).DisposeAsync();
        await WaitForLogAsync("doesn't get");

        clock.Advance(TimeSpan.FromDays(1));

        await SubscribeAsync(subscriber);
    }

    // Section "Publisher Interactions": the relay "MUST send a SUBSCRIBE request to each publisher that has published the subscription's namespace or prefix thereof".
    [Fact]
    public async Task All_that_announced_a_namespace_are_asked_at_once_and_the_first_yes_is_enough()
    {
        MoqtSession[] publishers = [await ConnectAsync(Everything), await ConnectAsync(Everything), await ConnectAsync(Everything)];
        await publishers[0].AnnounceAsync(["room", "anna"], Cancel);
        await publishers[1].AnnounceAsync(["room"], Cancel);
        await publishers[2].AnnounceAsync(["room"], Cancel);
        await (await ConnectAsync(Everything)).AnnounceAsync(["room", "ben"], Cancel);
        PublishedTrack[] tracks = [new(s_name), new(s_name)];

        Task<SubscribedTrack> subscribing = SubscribeAsync(await ConnectAsync(Everything));
        SubscribeRequest[] requests = [await ReadRequestAsync(publishers[0]), await ReadRequestAsync(publishers[1]), await ReadRequestAsync(publishers[2])];
        await requests[0].RejectAsync(RequestError.DoesNotExist, "secret words");
        await WaitForLogAsync("Session 1 doesn't send room-anna--video: DoesNotExist.");
        await requests[1].AcceptAsync(tracks[0]);
        SubscribedTrack subscribed = await subscribing;
        await requests[2].AcceptAsync(tracks[1]);
        await WaitForLogAsync("Session 3 publishes");
        await tracks[0].DisposeAsync();
        await WaitForLogAsync("Session 2 doesn't publish");
        await using GroupWriter group = tracks[1].StartGroup();
        await group.WriteAsync(new byte[] { 5 }, Cancel);

        Assert.Equal([5], (await subscribed.FirstAsync(Cancel)).Payload.ToArray());
        string log = ReadLog();
        Assert.DoesNotContain("secret words", log, StringComparison.Ordinal);
        Assert.DoesNotContain("Session 4 is asked", log, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_track_does_not_exist_once_all_publishers_have_said_no_or_nothing()
    {
        var clock = new TestClock();
        _relay = CreateRelay(new() { Time = clock, PublisherTimeout = TimeSpan.FromSeconds(2) });
        MoqtSession other = await ConnectAsync(Everything), silent = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        await other.AnnounceAsync(["room"], Cancel);
        await silent.AnnounceAsync(["room", "anna"], Cancel);

        Task<RequestError> failing = GetErrorAsync(SubscribeAsync(subscriber));
        await ReadRequestAsync(silent);
        await (await ReadRequestAsync(other)).RejectAsync(RequestError.DoesNotExist);
        await WaitForLogAsync("Session 1 doesn't send");
        Assert.False(failing.IsCompleted);
        clock.Advance(TimeSpan.FromSeconds(2));

        Assert.Equal(RequestError.DoesNotExist, await failing);
        Assert.Contains("Session 2 didn't say in time whether it has room-anna--video.", ReadLog(), StringComparison.Ordinal);
        _ = SubscribeAsync(subscriber);
        await ReadRequestAsync(other); // The next time, they are asked again.
    }

    // Section "Publisher Interactions": it "MUST send a SUBSCRIBE to the publisher that sent the PUBLISH_NAMESPACE for each matching subscription, unless it already
    // has a subscription to that Track from that publisher".
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Who_announces_a_namespace_later_is_asked_for_the_tracks_that_others_send(bool isOffered)
    {
        MoqtSession first = await ConnectAsync(Everything), later = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        PublishedTrack track = new(s_name), same = new(s_name);
        await (isOffered ? first.PublishAsync(track, Cancel) : first.AnnounceAsync(["room"], Cancel));
        Task<SubscribedTrack> subscribing = SubscribeAsync(subscriber);
        if (!isOffered)
        {
            await (await ReadRequestAsync(first)).AcceptAsync(track);
        }

        SubscribedTrack subscribed = await subscribing;
        await first.AnnounceAsync(["room", "anna"], Cancel);
        await subscriber.AnnounceAsync(["elsewhere"], Cancel);
        await later.AnnounceAsync(["room"], Cancel);
        SubscribeRequest request = await ReadRequestAsync(later);
        Assert.Equal(s_name, request.Track);
        Assert.Null(request.Message.Parameters.Fill); // What came before is there already.
        await request.AcceptAsync(same);
        await WaitForLogAsync("Session 2 publishes");
        await first.DisposeAsync();
        await WaitForLogAsync("Session 1 ended");
        await using GroupWriter group = same.StartGroup();
        await group.WriteAsync(new byte[] { 5 }, Cancel);

        Assert.Equal([5], (await subscribed.FirstAsync(Cancel)).Payload.ToArray());
        Assert.Equal(isOffered ? 1 : 2, ReadLog().Split("is asked").Length - 1);
    }

    [Fact]
    public async Task Who_announces_a_namespace_while_others_are_asked_can_still_have_the_track()
    {
        MoqtSession first = await ConnectAsync(Everything), later = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        await first.AnnounceAsync(["room"], Cancel);
        Task<SubscribedTrack> subscribing = SubscribeAsync(subscriber);
        SubscribeRequest request = await ReadRequestAsync(first);

        await later.AnnounceAsync(["room"], Cancel);
        SubscribeRequest second = await ReadRequestAsync(later);
        await request.RejectAsync(RequestError.DoesNotExist);
        await WaitForLogAsync("Session 1 doesn't send");
        await second.AcceptAsync(new(s_name));

        await subscribing;
    }

    [Fact]
    public async Task A_track_that_no_publisher_has_does_not_exist_until_someone_offers_it()
    {
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        await publisher.AnnounceAsync(["room"], Cancel);

        Task<RequestError> failing = GetErrorAsync(SubscribeAsync(subscriber));
        await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).RejectAsync(RequestError.DoesNotExist);
        Assert.Equal(RequestError.DoesNotExist, await failing);

        await publisher.PublishAsync(new(s_name), Cancel);
        await SubscribeAsync(subscriber);
    }

    [Fact]
    public async Task An_offer_goes_before_a_question_without_an_answer()
    {
        _relay = CreateRelay(new() { Time = new TestClock() }); // Its time for an answer never ends.
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        await publisher.AnnounceAsync(["room"], Cancel);
        Task<SubscribedTrack> subscribing = SubscribeAsync(subscriber);
        SubscribeRequest request = await ReadRequestAsync(publisher);
        PublishedTrack track = new(s_name), same = new(s_name);

        await publisher.PublishAsync(track, Cancel);

        SubscribedTrack subscribed = await subscribing;
        await WaitForLogAsync("subscribed to");
        track.TrySendDatagram(new byte[] { 5 });
        Assert.Equal([5], (await subscribed.FirstAsync(Cancel)).Payload.ToArray());
        await request.AcceptAsync(same); // The relay doesn't need it twice from the same session.
        await Wait.UntilAsync(() => !same.HasSubscribers);
        Assert.True(track.HasSubscribers);
    }

    // Section "Subscriptions": "An endpoint MAY SUBSCRIBE to a Track it is publishing, though only Relays are required to handle such a SUBSCRIBE."
    [Fact]
    public async Task A_session_can_get_its_own_track_and_hears_when_another_one_has_left()
    {
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        await publisher.AnnounceAsync(["room"], Cancel);
        Task<SubscribedTrack> own = SubscribeAsync(publisher);
        await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(s_name));
        await own;
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);

        await publisher.DisposeAsync();

        MoqtException error = await Assert.ThrowsAnyAsync<MoqtException>(async () => await subscribed.ToArrayAsync(Cancel));
        Assert.Contains("The publisher has left.", error.Message, StringComparison.Ordinal);
        Assert.Equal(RequestError.DoesNotExist, await GetErrorAsync(SubscribeAsync(subscriber)));
    }

    // Section "Session Termination Error Codes": UNAUTHORIZED is 0x2.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_session_without_a_pass_is_closed(bool rulesFail)
    {
        _rules.Error = rulesFail ? new InvalidOperationException("Can't ask.") : null;

        MoqtException refused = await Assert.ThrowsAnyAsync<MoqtException>(async () => throw await (await ConnectAsync(null)).Closed.WaitAsync(Cancel)); // It can come before the client has started.

        Assert.Equal(0x2ul, refused.ErrorCode);
        await Task.WhenAll(_serving);
        Assert.Contains("ession 1 was refused", ReadLog(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_track_ends_when_its_publisher_leaves_and_someone_else_can_publish_it_then()
    {
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        var track = new PublishedTrack(s_name);
        await publisher.PublishAsync(track, Cancel);
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);
        await track.StartGroup().WriteAsync(new byte[] { 1 }, Cancel);
        await subscribed.FirstAsync(Cancel);

        await publisher.DisposeAsync();

        await Assert.ThrowsAsync<MoqtException>(async () => await subscribed.FirstAsync(Cancel)); // The track isn't complete.
        Assert.Equal(PublishDoneStatus.InternalError, (await subscribed.Subscription.Done)?.Status);
        await (await ConnectAsync(Everything)).PublishAsync(new(s_name), Cancel);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Subscribers_wait_for_a_publisher_that_was_lost(bool isOffered)
    {
        _relay = CreateRelay(new() { Time = new TestClock() });
        var track = new PublishedTrack(s_name);
        await PublishAsync();
        InMemoryConnection connection = _lastConnection;
        MoqtSession ben = await ConnectAsync(Everything), cleo = await ConnectAsync(Everything);
        SubscribedTrack subscribed = await SubscribeAsync(ben);
        await WaitForLogAsync("Session 2 subscribed to"); // Datagrams that come before this are lost.
        track.TrySendDatagram(new byte[] { 1 });
        await using IAsyncEnumerator<MoqtObject> objects = subscribed.GetAsyncEnumerator(Cancel);
        Assert.Equal(1, await ReadAsync());

        await connection.LoseAsync();
        await WaitForLogAsync("Session 1 was lost");
        Task<SubscribedTrack> waiting = SubscribeAsync(cleo);
        await cleo.AnnounceAsync(["elsewhere"], Cancel); // By the answer to this, the relay has the other one too.
        Assert.False(waiting.IsCompleted);
        await PublishAsync();

        await waiting;
        track.TrySendDatagram(new byte[] { 2 });
        Assert.Equal(2, await ReadAsync());

        async Task PublishAsync()
        {
            MoqtSession publisher = await ConnectAsync(Everything);
            if (isOffered)
            {
                await publisher.PublishAsync(track, Cancel);
                return;
            }

            await publisher.AnnounceAsync(["room"], Cancel);
            Task<SubscribedTrack> own = SubscribeAsync(publisher); // So that there is a question the first time too.
            await (await ReadRequestAsync(publisher)).AcceptAsync(track);
            await own;
        }

        async Task<int> ReadAsync() => await objects.MoveNextAsync() ? objects.Current.Payload.Span[0] : -1;
    }

    /// <param name="draft">The draft that the publisher uses.</param>
    /// <param name="hasTrack">Whether the publisher has the track that someone asks for while it's away.</param>
    [Theory]
    [InlineData(18, true)]
    [InlineData(22, false)]
    [InlineData(23, true)]
    public async Task A_namespace_stays_while_its_publisher_is_away(int draft, bool hasTrack)
    {
        _relay = CreateRelay(new() { Time = new TestClock() });
        MoqtSession publisher = await ConnectAsync(Everything, draft);
        InMemoryConnection connection = _lastConnection;
        MoqtSession ben = await ConnectAsync(Everything), cleo = await ConnectAsync(Everything);
        await using IAsyncEnumerator<string> found = Find(ben, "room");
        await publisher.AnnounceAsync(["room"], Cancel);
        Assert.Equal("+room", await NextAsync(found));
        await cleo.AnnounceAsync(["another"], Cancel);

        await connection.LoseAsync();
        await WaitForLogAsync("Session 1 has gone");
        Assert.Equal("+room", await NextAsync(Find(cleo, "room")));
        Task<SubscribedTrack> waiting = SubscribeAsync(ben);
        await ben.AnnounceAsync(["elsewhere"], Cancel); // By the answer to this, the relay has the other one too.
        Assert.False(waiting.IsCompleted);
        Assert.Equal(RequestError.DoesNotExist, await GetErrorAsync(cleo.SubscribeAsync(new TrackName(["nowhere"], "video"), cancellationToken: Cancel)));

        MoqtSession back = await ConnectAsync(Everything, draft);
        await back.AnnounceAsync(["room"], Cancel);
        SubscribeRequest request = await ReadRequestAsync(back);
        Assert.False(waiting.IsCompleted);
        if (hasTrack)
        {
            await request.AcceptAsync(new PublishedTrack(s_name));
            await waiting;
        }
        else
        {
            await request.RejectAsync(RequestError.DoesNotExist);
            Assert.Equal(RequestError.DoesNotExist, await GetErrorAsync(waiting));
        }

        await back.AnnounceAsync(["room", "other"], Cancel);
        Assert.Equal("+room/other", await NextAsync(found)); // And nothing about the other one before.
    }

    // It can restart before the relay notices that its connection was lost. Then there is nothing to wait for.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Only_a_later_publisher_of_a_namespace_replaces_a_lost_one(bool isLater)
    {
        _relay = CreateRelay(new() { Time = new TestClock() });
        MoqtSession first = await ConnectAsync(Everything);
        InMemoryConnection connection = _lastConnection;
        MoqtSession second = await ConnectAsync(Everything);
        connection = isLater ? connection : _lastConnection;
        await first.AnnounceAsync(["room"], Cancel);
        await second.AnnounceAsync(["room"], Cancel);
        await connection.LoseAsync();
        await WaitForLogAsync("has gone");

        MoqtSession subscriber = await ConnectAsync(Everything);
        Task<SubscribedTrack> waiting = SubscribeAsync(subscriber);
        await (await ReadRequestAsync(isLater ? second : first)).RejectAsync(RequestError.DoesNotExist);
        if (!isLater)
        {
            await WaitForLogAsync("doesn't send");
            await subscriber.AnnounceAsync(["elsewhere"], Cancel);
            Assert.False(waiting.IsCompleted);
            await subscriber.AnnounceAsync(["room"], Cancel);
            await (await ReadRequestAsync(subscriber)).RejectAsync(RequestError.DoesNotExist);
        }

        Assert.Equal(RequestError.DoesNotExist, await GetErrorAsync(waiting));
    }

    [Fact]
    public async Task A_namespace_ends_if_its_publisher_doesnt_come_back_in_time()
    {
        var clock = new TestClock();
        var options = new RelayOptions { Time = clock };
        _relay = CreateRelay(options);
        MoqtSession publisher = await ConnectAsync(Everything);
        InMemoryConnection connection = _lastConnection;
        MoqtSession subscriber = await ConnectAsync(Everything);
        await using IAsyncEnumerator<string> found = Find(subscriber, "room");
        await publisher.AnnounceAsync(["room"], Cancel);
        Assert.Equal("+room", await NextAsync(found));

        await connection.LoseAsync();
        await WaitForLogAsync("Session 1 has gone");
        Task<SubscribedTrack> waiting = SubscribeAsync(subscriber);
        await clock.WaitForTimerAsync(options.PublisherReturnTime);
        clock.Advance(options.PublisherReturnTime);

        Assert.Equal("-room", await NextAsync(found));
        Assert.Equal(RequestError.DoesNotExist, await GetErrorAsync(waiting));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_track_ends_if_its_publisher_has_left_or_doesnt_come_back_in_time(bool isLost)
    {
        var clock = new TestClock();
        var options = new RelayOptions { Time = clock };
        _relay = CreateRelay(options);
        MoqtSession publisher = await ConnectAsync(Everything);
        InMemoryConnection connection = _lastConnection;
        await publisher.PublishAsync(new(s_name), Cancel);
        MoqtSession subscriber = await ConnectAsync(Everything);
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);

        await (isLost ? connection.LoseAsync() : publisher.DisposeAsync().AsTask());
        if (isLost)
        {
            await WaitForLogAsync("Session 1 was lost");
            Assert.False(subscribed.Subscription.Done.IsCompleted);
            clock.Advance(options.PublisherReturnTime);
        }

        Assert.Equal(PublishDoneStatus.InternalError, (await subscribed.Subscription.Done.WaitAsync(Cancel))?.Status);
        Assert.Equal(RequestError.DoesNotExist, await GetErrorAsync(SubscribeAsync(subscriber)));
        Assert.Equal(TimeSpan.FromSeconds(10), options.PublisherReturnTime);
        Assert.Throws<ArgumentOutOfRangeException>(() => new RelayOptions { PublisherReturnTime = TimeSpan.FromTicks(-1) });
    }

    [Fact]
    public async Task A_track_ends_at_once_if_its_publisher_drops_it_but_stays()
    {
        (InMemoryConnection publisher, InMemoryConnection server) = InMemoryConnection.CreatePair();
        await (await publisher.OpenStreamAsync(bidirectional: false, priority: 0, Cancel)).WriteAsync(Convert.FromHexString("af000000"), endStream: false);
        await ServeAsync(server, Everything);
        ITransportStream offer = await publisher.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);
        await offer.WriteAsync(Convert.FromHexString("1d0008" + "00" + "010161" + "0162" + "07" + "00"), endStream: false); // PUBLISH
        await WaitForLogAsync("publishes");
        SubscribedTrack subscribed = await (await ConnectAsync(Everything)).SubscribeAsync(new(["a"], "b"), cancellationToken: Cancel);

        offer.Reset(errorCode: 1);

        Assert.Equal(PublishDoneStatus.InternalError, (await subscribed.Subscription.Done.WaitAsync(Cancel))?.Status);
    }

    [Theory]
    [InlineData(5ul, "5/0 5/1")]
    [InlineData(6ul, "5/0 ! 6/0")]
    [InlineData(null, "5/0 !")] // Another one is there, but doesn't have it.
    public async Task A_group_goes_on_if_its_publisher_comes_back_with_it(ulong? nextGroup, string expected)
    {
        var clock = new TestClock();
        var options = new RelayOptions { Time = clock };
        _relay = CreateRelay(options);
        Publication first = await (await ConnectAsync(Everything)).PublishAsync(s_name, new(), [], Cancel);
        InMemoryConnection connection = _lastConnection;
        SubscribedTrack subscribed = await SubscribeAsync(await ConnectAsync(Everything));
        await first.OpenSubgroup(groupId: 5).WriteAsync(0, new byte[] { 1 });
        List<string> read = [];
        Task reading = ReadAsync();
        await Wait.UntilAsync(() => read.Count == 1);

        await (nextGroup is null ? PublishAsync() : connection.LoseAsync());
        await connection.LoseAsync();
        await WaitForLogAsync("Session 1 doesn't publish");
        if (nextGroup is { } group)
        {
            Publication second = await PublishAsync();
            SubgroupSender subgroup = second.OpenSubgroup(group, startsSubgroup: group != 5);
            await subgroup.WriteAsync(group == 5 ? 1ul : 0, new byte[] { 1 });
            await subgroup.EndAsync();
            // It doesn't answer the request for what was missed. Its session waits 5 seconds for that, and a later group doesn't.
            await clock.WaitForTimerAsync(options.ReorderingTimeout, count: group == 5 ? 1 : 2).WaitAsync(TimeSpan.FromSeconds(4), Cancel);
            clock.Advance(options.ReorderingTimeout);
        }
        else
        {
            await clock.WaitForTimerAsync(options.ReorderingTimeout);
            clock.Advance(options.ReorderingTimeout);
        }

        await reading.WaitAsync(Cancel);
        Assert.Equal(expected, string.Join(' ', read));

        async Task<Publication> PublishAsync() => await (await ConnectAsync(Everything)).PublishAsync(s_name, new() { LargestObject = new(5, 0) }, [], Cancel);

        async Task ReadAsync()
        {
            while (read.Count < expected.Split(' ').Length)
            {
                try
                {
                    MoqtObject item = await subscribed.FirstAsync(Cancel);
                    read.Add($"{item.Group}/{item.Id}");
                }
                catch (MoqtException)
                {
                    read.Add("!"); // The rest of a group is missing. The next loop goes on after it.
                }
            }
        }
    }

    // Section "Multiple Publishers": relays "MUST handle Objects for the same Track from multiple publishers and forward them".
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_group_goes_on_with_another_publisher_that_is_behind(bool isLost)
    {
        var clock = new TestClock();
        var options = new RelayOptions { Time = clock };
        _relay = CreateRelay(options);
        MoqtSession leaving = await ConnectAsync(Everything);
        InMemoryConnection connection = _lastConnection;
        Publication first = await leaving.PublishAsync(s_name, new(), [], Cancel);
        Publication second = await (await ConnectAsync(Everything)).PublishAsync(s_name, new(), [], Cancel);
        InMemoryConnection other = _lastConnection;
        SubscribedTrack subscribed = await SubscribeAsync(await ConnectAsync(Everything));
        await first.OpenSubgroup(groupId: 5).WriteAsync(0, new byte[] { 1 });
        Assert.Equal(new(5, 0), await ReadAsync());

        await (isLost ? connection.LoseAsync() : leaving.DisposeAsync().AsTask());
        await WaitForLogAsync("Session 1 doesn't publish");
        SubgroupSender subgroup = second.OpenSubgroup(groupId: 5);
        await subgroup.WriteAsync(0, new byte[] { 1 });
        await subgroup.WriteAsync(1, new byte[] { 1 });
        Assert.Equal(new(5, 1), await ReadAsync());

        await other.LoseAsync(); // Now it waits for this one, and no longer for the first one.
        await WaitForLogAsync("Session 2 was lost");
        await clock.WaitForTimerAsync(options.ReorderingTimeout);
        clock.Advance(options.ReorderingTimeout);
        Publication third = await (await ConnectAsync(Everything)).PublishAsync(s_name, new() { LargestObject = new(5, 1) }, [], Cancel);
        await third.OpenSubgroup(groupId: 5, startsSubgroup: false).WriteAsync(2, new byte[] { 1 });
        await clock.WaitForTimerAsync(options.ReorderingTimeout); // It doesn't answer the request for what was missed.
        clock.Advance(options.ReorderingTimeout);
        Assert.Equal(new(5, 2), await ReadAsync());

        async Task<Location> ReadAsync()
        {
            MoqtObject item = await subscribed.FirstAsync(Cancel);
            return new(item.Group, item.Id);
        }
    }

    // A publisher that has crashed is there until its connection times out, and it can have started again by then.
    [Fact]
    public async Task A_group_doesnt_wait_for_a_silent_publisher_if_another_one_has_a_later_group()
    {
        var clock = new TestClock();
        var options = new RelayOptions { Time = clock };
        _relay = CreateRelay(options);
        Publication silent = await (await ConnectAsync(Everything)).PublishAsync(s_name, new(), [], Cancel);
        SubscribedTrack subscribed = await SubscribeAsync(await ConnectAsync(Everything));
        await silent.OpenSubgroup(groupId: 5).WriteAsync(0, new byte[] { 1 });
        Assert.Equal(5ul, (await subscribed.FirstAsync(Cancel)).Group);

        Publication other = await (await ConnectAsync(Everything)).PublishAsync(s_name, new() { LargestObject = new(5, 0) }, [], Cancel);
        await other.OpenSubgroup(groupId: 6).WriteAsync(0, new byte[] { 1 });
        await clock.WaitForTimerAsync(options.PublisherReturnTime);
        clock.Advance(options.PublisherReturnTime);

        await Assert.ThrowsAsync<MoqtException>(async () => await subscribed.FirstAsync(Cancel)); // The rest of the group is missing.
        Assert.Equal(6ul, (await subscribed.FirstAsync(Cancel)).Group);
    }

    /// <param name="draft">The draft that the publisher uses.</param>
    /// <param name="isOffered">Whether it offers the track. Otherwise, the relay asks for it.</param>
    /// <param name="written">What it writes before it's lost: + starts a group, a dot is an object and ! ends the group.</param>
    /// <param name="writtenAway">What it writes while it's away.</param>
    /// <param name="writtenBack">What it writes once it's back.</param>
    /// <param name="expected">What a subscriber reads, where ! says that something is missing.</param>
    [Theory]
    [InlineData(18, true, "+..", ".", ".!", "0/0 0/1 0/2 0/3 end")]
    [InlineData(18, false, "+..", ".", "!", "0/0 0/1 0/2 end")]
    [InlineData(22, true, "+..", ".!", "+.!", "0/0 0/1 0/2 1/0 end")]
    [InlineData(22, false, "+..", "..", "..!", "0/0 0/1 0/2 0/3 0/4 0/5 end")]
    [InlineData(23, true, "+..", "", ".!", "0/0 0/1 0/2 end")]
    [InlineData(23, false, "+..", ".!", "+.!", "0/0 0/1 0/2 1/0 end")]
    [InlineData(18, true, "+.", ".!+.", ".!", "0/0 ! 1/0 1/1 end")] // The publisher only keeps its newest group.
    [InlineData(23, false, "+.", ".!+..", ".!", "0/0 ! 1/0 1/1 1/2 end")]
    public async Task What_was_missed_comes_from_a_publisher_that_is_back(int draft, bool isOffered, string written, string writtenAway, string writtenBack, string expected)
    {
        var clock = new TestClock();
        var options = new RelayOptions { Time = clock };
        _relay = CreateRelay(options);
        var track = new PublishedTrack(s_name) { MaxNewestGroupSize = 10_000 };
        GroupWriter? group = null;
        InMemoryConnection connection = await PublishAsync();
        SubscribedTrack subscribed = await SubscribeAsync(await ConnectAsync(Everything));
        List<string> read = [];
        Task reading = ReadAsync();
        await WriteAsync(written);
        await Wait.UntilAsync(() => read.Count == written.Count(item => item == '.'));

        await connection.LoseAsync();
        await WaitForLogAsync("was lost");
        await WriteAsync(writtenAway);
        await PublishAsync();
        if (writtenBack.StartsWith('+'))
        {
            await Wait.UntilAsync(() => read.Count == (written + writtenAway).Count(item => item == '.')); // The publisher doesn't have them after that.
        }

        await WriteAsync(writtenBack);
        if (expected.Contains('!', StringComparison.Ordinal))
        {
            await clock.WaitForTimerAsync(options.ReorderingTimeout, count: 2); // The first one is for the request.
            clock.Advance(options.ReorderingTimeout);
        }

        await Wait.UntilAsync(() => read.Count == expected.Split(' ').Length - 1); // All but its end, which would be too early for the relay's request.
        await track.DisposeAsync();
        await reading.WaitAsync(Cancel);
        Assert.Equal(expected, string.Join(' ', read));

        async Task<InMemoryConnection> PublishAsync()
        {
            MoqtSession publisher = await ConnectAsync(Everything, draft);
            InMemoryConnection own = _lastConnection;
            if (isOffered)
            {
                await publisher.PublishAsync(track, Cancel);
                return own;
            }

            await publisher.AnnounceAsync(["room"], Cancel);
            _ = SubscribeAsync(publisher); // So that there is a question the first time too.
            await (await ReadRequestAsync(publisher)).AcceptAsync(track);
            return own;
        }

        async Task WriteAsync(string items)
        {
            foreach (char item in items)
            {
                group = item == '+' ? track.StartGroup() : group;
                await (item == '.' ? group!.WriteAsync(new byte[] { 1 }, Cancel) : item == '!' ? group!.DisposeAsync() : ValueTask.CompletedTask);
            }
        }

        async Task ReadAsync()
        {
            ulong? first = null;
            while (read.LastOrDefault() != "end")
            {
                try
                {
                    await foreach (MoqtObject item in subscribed.WithCancellation(Cancel))
                    {
                        first ??= item.Group;
                        read.Add($"{item.Group - first}/{item.Id}");
                    }

                    read.Add("end");
                }
                catch (MoqtException)
                {
                    read.Add("!");
                }
            }
        }
    }

    // Objects with the same numbers count as the same ones, so the subscribers wouldn't get them.
    [Fact]
    public async Task A_track_ends_if_its_publisher_comes_back_and_starts_over()
    {
        _relay = CreateRelay(new() { Time = new TestClock() });
        Publication first = await (await ConnectAsync(Everything)).PublishAsync(s_name, new(), [], Cancel);
        InMemoryConnection connection = _lastConnection;
        MoqtSession subscriber = await ConnectAsync(Everything);
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);
        await WriteAsync(first, 1);
        await subscribed.FirstAsync(Cancel);
        await connection.LoseAsync();
        await WaitForLogAsync("Session 1 was lost");

        Publication second = await (await ConnectAsync(Everything)).PublishAsync(s_name, new(), [], Cancel);

        await Assert.ThrowsAsync<MoqtException>(async () => await subscribed.FirstAsync(Cancel)); // The track isn't complete.
        SubscribedTrack again = await SubscribeAsync(subscriber);
        await WriteAsync(second, 1);
        Assert.Equal([1], (await again.FirstAsync(Cancel)).Payload.ToArray());
    }

    // It can restart before the relay notices that its connection was lost. Until then, both of them publish the track.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_track_starts_over_if_only_a_publisher_that_restarted_is_left(bool hasStreams)
    {
        var clock = new TestClock();
        var options = new RelayOptions { Time = clock };
        _relay = CreateRelay(options);
        Publication first = await (await ConnectAsync(Everything)).PublishAsync(s_name, new(), [], Cancel);
        InMemoryConnection connection = _lastConnection;
        MoqtSession subscriber = await ConnectAsync(Everything);
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);
        await WriteAsync(first, 7);
        Assert.Equal(7ul, (await subscribed.FirstAsync(Cancel)).Group);
        Publication second = await (await ConnectAsync(Everything)).PublishAsync(s_name, new(), [], Cancel);
        SubgroupSender subgroup = second.OpenSubgroup(groupId: 0);
        await SendAsync(0);
        Assert.Equal(0ul, (await subscribed.FirstAsync(Cancel)).Group); // Nobody had this one yet, so the track is the same one so far.

        await connection.LoseAsync();
        await WaitForLogAsync("Session 1 doesn't publish");
        clock.Advance(options.PublisherReturnTime);
        await SendAsync(1);

        await Assert.ThrowsAsync<MoqtException>(async () => await subscribed.FirstAsync(Cancel)); // The track isn't complete.
        SubscribedTrack again = await SubscribeAsync(subscriber);
        await WaitForLogAsync("subscribed to"); // Datagrams that come before this are lost.
        await SendAsync(2);
        await again.FirstAsync(item => item.Payload.Span[0] == 2, Cancel); // Object 1 can still come before it.
        await SendAsync(7);
        Assert.Equal(7, (await again.FirstAsync(Cancel)).Payload.Span[0]);

        async Task SendAsync(byte number)
        {
            if (hasStreams)
            {
                await subgroup.WriteAsync(number, new[] { number });
            }
            else
            {
                second.TrySend(new(TrackAlias: 0, number, ObjectId: 0, Priority: null, new[] { number }));
            }
        }
    }

    [Fact]
    public async Task A_relay_that_stops_doesnt_wait_for_a_publisher()
    {
        _relay = CreateRelay(new() { Time = new TestClock() });
        await (await ConnectAsync(Everything)).PublishAsync(new(s_name), Cancel);
        await _lastConnection.LoseAsync();
        await WaitForLogAsync("Session 1 was lost");

        await _stopping.CancelAsync();

        await Task.WhenAll(_serving).WaitAsync(Cancel);
    }

    // Section "Multiple Publishers": relays "MUST handle Objects for the same Track from multiple publishers and forward them".
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_track_goes_on_until_its_last_publisher_has_left(bool isEnded)
    {
        MoqtSession[] publishers = [await ConnectAsync(Everything, draft: 18), await ConnectAsync(Everything, draft: 23)];
        Publication[] tracks = [await publishers[0].PublishAsync(s_name, new(), [], Cancel), await publishers[1].PublishAsync(s_name, new(), [], Cancel)];
        SubscribedTrack subscribed = await SubscribeAsync(await ConnectAsync(Everything));
        await using IAsyncEnumerator<MoqtObject> objects = subscribed.GetAsyncEnumerator(Cancel);

        await WriteAsync(tracks[0], 1);
        await WriteAsync(tracks[1], 1);
        await WriteAsync(tracks[1], 2);
        Assert.Equal(1, await ReadAsync());
        Assert.Equal(2, await ReadAsync());
        await (isEnded ? tracks[0].EndAsync(PublishDoneStatus.TrackEnded, "") : publishers[0].DisposeAsync().AsTask());
        await WaitForLogAsync("Session 1 doesn't publish");
        await WriteAsync(tracks[1], 3);
        Assert.Equal(3, await ReadAsync());
        await tracks[1].EndAsync(PublishDoneStatus.TrackEnded, "");
        Assert.False(await objects.MoveNextAsync());
        Assert.Equal(PublishDoneStatus.TrackEnded, (await subscribed.Subscription.Done)?.Status);
        await publishers[1].AnnounceAsync(["room"], Cancel);
        _ = SubscribeAsync(publishers[1]);
        await publishers[1].ReadRequestsAsync(Cancel).FirstAsync(Cancel); // By now, the relay has forgotten the track, so it asks.

        async Task<int> ReadAsync() => await objects.MoveNextAsync() ? objects.Current.Payload.Span[0] : -1;
    }

    // Section "Multiple Publishers": "Implementations can consider the establishment or idle time of the session or subscription" to choose which one to reject or disconnect.
    [Fact]
    public async Task The_publisher_that_was_silent_the_longest_makes_room_for_another_one()
    {
        var clock = new TestClock();
        _relay = CreateRelay(new() { Time = clock, MaxPublishersPerTrack = 2 });
        Publication[] tracks = [await OfferAsync(), await OfferAsync()];
        SubscribedTrack subscribed = await SubscribeAsync(await ConnectAsync(Everything));
        await WaitForLogAsync("subscribed to");
        clock.Advance(TimeSpan.FromSeconds(1));
        tracks[0].TrySend(new(TrackAlias: 0, GroupId: 1, ObjectId: 0, Priority: null, new byte[] { 1 }));
        await subscribed.FirstAsync(Cancel);

        Publication third = await OfferAsync();
        await Wait.UntilAsync(() => tracks[1].Over.IsCancellationRequested);
        clock.Advance(TimeSpan.FromSeconds(1));
        await WriteAsync(tracks[0], 2);
        await subscribed.FirstAsync(Cancel);
        await OfferAsync();
        await Wait.UntilAsync(() => third.Over.IsCancellationRequested);

        Assert.False(tracks[0].Over.IsCancellationRequested);
        Assert.Equal(4, new RelayOptions().MaxPublishersPerTrack);
        Assert.Throws<ArgumentOutOfRangeException>(() => new RelayOptions { MaxPublishersPerTrack = 0 });

        async Task<Publication> OfferAsync() => await (await ConnectAsync(Everything)).PublishAsync(s_name, new(), [], Cancel);
    }

    [Fact]
    public async Task A_track_that_was_asked_for_stays_while_someone_offers_it_too()
    {
        var clock = new TestClock();
        var options = new RelayOptions { Time = clock };
        _relay = CreateRelay(options);
        MoqtSession asked = await ConnectAsync(Everything), offering = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        await asked.AnnounceAsync(["room"], Cancel);
        Task<SubscribedTrack> subscribing = SubscribeAsync(subscriber);
        var track = new PublishedTrack(s_name);
        await (await asked.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(track);
        SubscribedTrack subscribed = await subscribing;
        await offering.PublishAsync(new(s_name), Cancel);

        await subscribed.DisposeAsync();
        await WaitForLogAsync("doesn't get");
        clock.Advance(options.UnusedTrackTime);
        await (await SubscribeAsync(subscriber)).DisposeAsync(); // Nobody was asked again.
        await WaitForLogAsync("doesn't get");
        clock.Advance(options.UnusedTrackTime);
        Assert.True(track.HasSubscribers);

        await offering.DisposeAsync();
        await WaitForLogAsync("doesn't publish");
        clock.Advance(options.UnusedTrackTime);
        await Wait.UntilAsync(() => !track.HasSubscribers);
    }

    // Section "Closing Subgroup Streams": a relay that doesn't forward all of a subgroup has to reset its stream.
    [Fact]
    public async Task An_object_that_is_too_large_ends_its_group_early()
    {
        MoqtSession publisher = await ConnectAsync(Everything, maxObjectSize: 1000), subscriber = await ConnectAsync(Everything);
        var track = new PublishedTrack(s_name);
        await publisher.PublishAsync(track, Cancel);
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);
        await using GroupWriter group = track.StartGroup();
        await group.WriteAsync(new byte[1000], Cancel);
        SubgroupReader part = await subscribed.Subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        Assert.True(await part.ReadAsync()); // Now, because a reset can overtake what nobody has read.

        await group.WriteAsync(new byte[1001], Cancel);

        await Assert.ThrowsAsync<QuicException>(async () => await part.ReadAsync());
    }

    [Fact]
    public async Task A_publisher_that_has_left_is_served_until_everything_has_arrived()
    {
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        var track = new PublishedTrack(s_name);
        await publisher.PublishAsync(track, Cancel);
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);
        await using (GroupWriter group = track.StartGroup())
        {
            await group.WriteAsync(new byte[500_000], Cancel);
        }

        await track.DisposeAsync();
        await WaitForLogAsync("doesn't publish"); // The relay has read all of it, which a closed connection would lose.
        await publisher.DisposeAsync();
        await WaitForLogAsync("Session 1 ended");

        Assert.False(_serving[0].IsCompleted);
        Assert.Equal(500_000, (await subscribed.SingleAsync(Cancel)).Payload.Length);
        await _serving[0];
    }

    // Section "Malformed Tracks": it "MUST immediately terminate downstream subscriptions with PUBLISH_DONE" and the code MALFORMED_TRACK, 0x12.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_track_that_breaks_a_rule_ends_for_everyone_but_its_session_goes_on(bool inDatagram)
    {
        MoqtSession publisher = await ConnectAsync(Everything), subscriber = await ConnectAsync(Everything);
        Publication publication = await publisher.PublishAsync(s_name, new(), [], Cancel);
        Publication other = await (await ConnectAsync(Everything)).PublishAsync(s_name, new(), [], Cancel);
        SubscribedTrack subscribed = await SubscribeAsync(subscriber);
        byte[] properties = [0x0E, 0x01]; // DEFAULT_PUBLISHER_PRIORITY, which an object can't have.

        if (inDatagram)
        {
            publication.TrySend(new(TrackAlias: 0, GroupId: 1, ObjectId: 0, Priority: null, new byte[] { 1 }, Properties: properties));
        }
        else
        {
            await publication.OpenSubgroup(1, hasProperties: true).WriteAsync(0, new byte[] { 1 }, properties: properties);
        }

        Assert.Equal((PublishDoneStatus)0x12, (await subscribed.Subscription.Done.WaitAsync(Cancel))?.Status);
        await Wait.UntilAsync(() => other.Over.IsCancellationRequested);
        await publisher.PublishAsync(new(new(["room", "anna"], "sound")), Cancel);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Logs_tell_what_happens_and_leave_out_names_if_you_want(bool logNames)
    {
        _relay = CreateRelay(new() { LogNames = logNames });
        var pass = new RelayPass("secret-room") { Label = "Anna", Publish = [[]], Subscribe = [[]] };
        MoqtSession publisher = await ConnectAsync(pass);
        await publisher.PublishAsync(new(s_name), Cancel);
        await SubscribeAsync(publisher);
        await GetErrorAsync(publisher.SubscribeAsync(new(["room"], "missing"), cancellationToken: Cancel));
        await publisher.DisposeAsync();
        await Task.WhenAll(_serving);

        string all = ReadLog();
        Assert.Contains("Session 1 was let in", all, StringComparison.Ordinal);
        Assert.Contains("Session 1 publishes", all, StringComparison.Ordinal);
        Assert.Contains("Session 1 ended", all, StringComparison.Ordinal);
        Assert.DoesNotContain("comes from", all, StringComparison.Ordinal); // Addresses are only there if you ask for them.
        Assert.All(["Anna", "secret-room", "room-anna--video", "room--missing"], name => Assert.Equal(logNames, all.Contains(name, StringComparison.Ordinal)));
    }

    [Fact]
    public async Task Sessions_are_closed_when_the_relay_stops()
    {
        MoqtSession session = await ConnectAsync(Everything);
        await session.PublishAsync(new(s_name), Cancel);

        await _stopping.CancelAsync();

        await Task.WhenAll(_serving).WaitAsync(Cancel);
        Assert.Equal(0ul, (await session.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    private static async Task<RequestError> GetErrorAsync(Task request) => (await Assert.ThrowsAsync<RequestException>(() => request)).Error;

    private static async Task WriteAsync(Publication track, ulong group)
    {
        SubgroupSender subgroup = track.OpenSubgroup(group);
        await subgroup.WriteAsync(0, new byte[] { (byte)group });
        await subgroup.EndAsync();
    }

    private static async Task<SubscribeRequest> ReadRequestAsync(MoqtSession publisher) => await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel);

    private static Task<SubscribedTrack> SubscribeAsync(MoqtSession session) => session.SubscribeAsync(s_name, cancellationToken: Cancel);

    /// <summary>Returns the next change, like +a/b or -a/b, or null at the end.</summary>
    private static async Task<string?> NextAsync(IAsyncEnumerator<string> changes) =>
        await changes.MoveNextAsync().AsTask().WaitAsync(Cancel) ? changes.Current : null;

    private static IAsyncEnumerator<string> Find(MoqtSession session, params string[] prefix) => session.FindNamespacesAsync(prefix, Cancel)
        .Select(change => $"{(change.IsPublished ? "+" : "-")}{string.Join('/', change.Namespace)}").GetAsyncEnumerator(Cancel);

    private async Task WaitForLogAsync(string text)
    {
        while (await _log.Lines.ReadAsync(Cancel) is var (_, line))
        {
            _heard.Add(line);
            if (line.Contains(text, StringComparison.Ordinal))
            {
                return;
            }
        }
    }

    /// <summary>Returns everything so far.</summary>
    private string ReadLog()
    {
        while (_log.Lines.TryRead(out (LogLevel, string Text) line))
        {
            _heard.Add(line.Text);
        }

        return string.Join('\n', _heard);
    }

    private MoqtRelay CreateRelay(RelayOptions options) => new(_rules, new LoggerFactory([_log]).CreateLogger<MoqtRelay>(), options);

    /// <summary>Connects a client, which gets this pass.</summary>
    private async Task<MoqtSession> ConnectAsync(RelayPass? pass, int draft = 22, int maxObjectSize = 1 << 20)
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair(draft);
        _lastConnection = client;
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel);
        await ServeAsync(server, pass, maxObjectSize);
        return await connecting;
    }

    private async Task ServeAsync(InMemoryConnection server, RelayPass? pass, int maxObjectSize = 1 << 20)
    {
        MoqtSession accepted = await MoqtSession.StartAsync(server, isServer: true, new(), Cancel, new() { IsForRelay = true, MaxObjectSize = maxObjectSize });
        _rules.Next = pass;
        _serving.Add(_relay.ServeAsync(accepted, _stopping.Token));
    }

    private sealed class Rules : RelayRules
    {
        public RelayPass? Next { get; set; }

        public Exception? Error { get; set; }

        public override Task<RelayPass?> AdmitAsync(RelayVisitor visitor, CancellationToken cancellationToken) => Error is null ? Task.FromResult(Next) : throw Error;
    }
}
