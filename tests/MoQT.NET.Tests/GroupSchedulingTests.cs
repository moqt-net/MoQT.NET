namespace MoQT.NET.Tests;

// Drafts 18, 22 and 23, section "Scheduling Algorithm": "the group order of the associated subscription is used to decide the one that is scheduled to be sent first".
// Section "DEFAULT PUBLISHER GROUP ORDER": "If omitted, the publisher's preference is Ascending".
public class GroupSchedulingTests
{
    private const int Large = 200_000; // Much more than a stream takes before anyone reads it.

    private static readonly TrackName s_name = new(["live", "room-1"], "chat");
    private static readonly TimeSpan s_limit = TimeSpan.FromSeconds(30);

    private readonly TestClock _time = new();
    private InMemoryConnection? _connection;

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    public async Task The_group_that_was_written_first_is_sent_first(int draft)
    {
        var track = new PublishedTrack(s_name);
        Subscription subscription = await SubscribeAsync(track, draft: draft);
        GroupWriter second = track.StartGroup(), first = track.StartGroup(); // An application can write to a later one first.
        await WriteAsync(first, Large, Large);
        await WriteAsync(second, 1);

        await using IAsyncEnumerator<SubgroupReader> groups = subscription.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        Assert.Equal((first.Id, 2), await ReadAsync(await NextAsync(groups)));
        Assert.Equal((second.Id, 1), await ReadAsync(await NextAsync(groups)));

        Assert.InRange(_connection!.WrittenBefore.Last(), 2 * Large, long.MaxValue);
    }

    // "If two objects have the same subscriber priority, but different publisher priorities, the one with the highest publisher priority is scheduled to be sent first."
    [Fact]
    public async Task What_matters_more_goes_before_an_older_group()
    {
        var track = new PublishedTrack(s_name);
        Subscription subscription = await SubscribeAsync(track);
        GroupWriter first = track.StartGroup(), second = track.StartGroup();
        SubgroupWriter extra = first.StartSubgroup(priority: 200);
        await extra.WriteAsync(new byte[Large], Cancel);
        await using IAsyncEnumerator<SubgroupReader> parts = subscription.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        SubgroupReader unread = await NextAsync(parts);
        await extra.WriteAsync(new byte[Large], Cancel);
        await first.DisposeAsync();
        await WriteAsync(second, Large, 1);

        Assert.Equal((first.Id, 1ul), (unread.Group, unread.Subgroup)); // It was the only one that had something to send.
        Assert.Equal((first.Id, 0), await ReadAsync(await NextAsync(parts)));
        Assert.Equal((second.Id, 2), await ReadAsync(await NextAsync(parts)));
        Assert.Equal((first.Id, 2), await ReadAsync(unread));
    }

    // "If two objects [...] belong to the same group of the same track, [...] the one with the lowest Subgroup ID [...] is scheduled to be sent first."
    [Fact]
    public async Task Equal_subgroups_are_sent_by_group_and_number()
    {
        var track = new PublishedTrack(s_name);
        Subscription subscription = await SubscribeAsync(track);
        GroupWriter blocking = track.StartGroup(), first = track.StartGroup(), second = track.StartGroup();
        await WriteAsync(blocking, Large, Large); // Until this has been read, the others wait for their turn.
        SubgroupWriter firstExtra = first.StartSubgroup(), secondExtra = second.StartSubgroup();
        await firstExtra.WriteAsync(new byte[1], Cancel);
        await WriteAsync(first, 1);
        await secondExtra.WriteAsync(new byte[1], Cancel);
        await WriteAsync(second, 1);

        await using IAsyncEnumerator<SubgroupReader> parts = subscription.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        await ReadAsync(await NextAsync(parts));
        foreach ((ulong, ulong) expected in new[] { (first.Id, 0ul), (first.Id, 1ul), (second.Id, 0ul), (second.Id, 1ul) })
        {
            SubgroupReader part = await NextAsync(parts);
            Assert.Equal(expected, (part.Group, part.Subgroup));
        }
    }

    // Each stream waits for its turn, and some for the start of another one. If two did that for each other, nothing would arrive any more.
    [Theory]
    [InlineData(GroupScheduling.OldestFirst)]
    [InlineData(GroupScheduling.SideBySide)]
    public async Task Subgroups_written_in_any_order_all_arrive(GroupScheduling scheduling)
    {
        for (int seed = 0; seed < 50; seed++)
        {
            var random = new Random(seed);
            var track = new PublishedTrack(s_name) { GroupScheduling = scheduling };
            Subscription subscription = await SubscribeAsync(track);
            Task<int> reading = new SubscribedTrack(subscription).CountAsync(Cancel).AsTask();
            GroupWriter[] groups = [track.StartGroup(), track.StartGroup(), track.StartGroup()];
            SubgroupWriter[] parts = [.. groups.Select(group => group.Main), .. groups.SelectMany(group => new[] { group.StartSubgroup((byte)random.Next(120, 136)), group.StartSubgroup() })];
            for (int i = 0; i < 60; i++)
            {
                await random.GetItems(parts, 1)[0].WriteAsync(new byte[random.Next(4) == 0 ? Large / 2 : 10], Cancel);
            }

            foreach (GroupWriter group in groups)
            {
                await group.DisposeAsync();
            }

            await track.DisposeAsync().AsTask().WaitAsync(s_limit, Cancel);
            Assert.True(await reading.WaitAsync(s_limit, Cancel) == 60, $"Something is missing with the seed {seed}.");
        }
    }

    // Section "GROUP ORDER Parameter": "Descending (0x2)". Until that can be followed, the opposite would be worse than no order.
    [Theory]
    [InlineData(GroupScheduling.SideBySide, false)]
    [InlineData(GroupScheduling.OldestFirst, true)]
    public async Task Groups_can_be_sent_side_by_side(GroupScheduling scheduling, bool wantsNewestFirst)
    {
        var track = new PublishedTrack(s_name) { GroupScheduling = scheduling };
        Subscription subscription = await SubscribeAsync(track, wantsNewestFirst ? new() { GroupOrder = GroupOrder.Descending } : null);
        GroupWriter first = track.StartGroup(), second = track.StartGroup();
        await WriteAsync(first, Large, Large);
        await WriteAsync(second, Large, Large);

        await using IAsyncEnumerator<SubgroupReader> groups = subscription.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        SubgroupReader unread = await NextAsync(groups);
        Assert.Equal((second.Id, 2), await ReadAsync(await NextAsync(groups)));
        Assert.Equal((first.Id, 2), await ReadAsync(unread));
    }

    [Fact]
    public async Task An_open_group_only_goes_first_while_it_has_objects()
    {
        var track = new PublishedTrack(s_name);
        Subscription subscription = await SubscribeAsync(track);
        GroupWriter first = track.StartGroup(), second = track.StartGroup();
        await first.WriteAsync(new byte[1], Cancel);
        await WriteAsync(second, Large, Large);

        await using IAsyncEnumerator<SubgroupReader> groups = subscription.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        SubgroupReader open = await NextAsync(groups), blocked = await NextAsync(groups);
        await WriteAsync(first, 1);

        Assert.Equal((first.Id, 2), await ReadAsync(open)); // Though the other one is in the middle of an object.
        Assert.Equal((second.Id, 2), await ReadAsync(blocked));
    }

    // Otherwise, each short group would wait until the one before it has arrived.
    [Fact]
    public async Task The_next_group_starts_when_all_of_the_one_before_is_on_its_way()
    {
        var track = new PublishedTrack(s_name);
        Subscription subscription = await SubscribeAsync(track);
        GroupWriter first = track.StartGroup(), second = track.StartGroup();
        await WriteAsync(first, 1, SubgroupStream.MaxPartLength); // The stream has no room for more than this until someone reads it.
        await WriteAsync(second, 1);

        await using IAsyncEnumerator<SubgroupReader> groups = subscription.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        SubgroupReader unread = await NextAsync(groups);
        Assert.Equal((second.Id, 1), await ReadAsync(await NextAsync(groups)));
        Assert.Equal((first.Id, 2), await ReadAsync(unread));
    }

    // Section "Delivery Timeouts and Data Reliability": DELIVERY_TIMEOUT is 0x2.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_group_that_isnt_wanted_any_more_makes_way(bool isTooOld)
    {
        var maxAge = TimeSpan.FromSeconds(2);
        var track = new PublishedTrack(s_name, isTooOld ? Delivery.Live(maxAge) : null) { Time = _time };
        Subscription subscription = await SubscribeAsync(track);
        GroupWriter first = track.StartGroup(), second = track.StartGroup();
        await first.WriteAsync(new byte[Large], Cancel);
        await first.WriteAsync(new byte[Large], Cancel);
        await using IAsyncEnumerator<SubgroupReader> groups = subscription.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        SubgroupReader unwanted = await NextAsync(groups);
        if (isTooOld)
        {
            await _time.WaitForTimerAsync(maxAge);
            _time.Advance(maxAge / 2);
            await WriteAsync(second, 1);
            _time.Advance(maxAge / 2);
        }
        else
        {
            await WriteAsync(second, 1);
            unwanted.Cancel();
        }

        Assert.Equal((second.Id, 1), await ReadAsync(await NextAsync(groups)));
    }

    // Section "PUBLISH_DONE": TOO_FAR_BEHIND is 0x5.
    [Fact]
    public async Task Groups_that_wait_dont_outlast_their_subscription()
    {
        var track = new PublishedTrack(s_name) { Time = _time };
        Subscription subscription = await SubscribeAsync(track);
        for (int i = 0; i < 3; i++)
        {
            await WriteAsync(track.StartGroup(), Large, Large);
        }

        await Wait.UntilAsync(() => _connection!.LastOpened!.Written > SubgroupStream.MaxPartLength); // From here on, nothing more is taken.
        Task ending = track.DisposeAsync().AsTask(); // Which waits for all of them.
        _time.Advance(track.SubscriberTimeout);

        await ending.WaitAsync(s_limit, Cancel);
        Assert.Equal((PublishDoneStatus)0x5, (await subscription.Done.WaitAsync(s_limit, Cancel))?.Status);
    }

    // Section "Scheduling Algorithm": for different subscriptions, "the expectation is that all subscriptions will be able to send some data".
    [Fact]
    public async Task Tracks_dont_wait_for_each_other()
    {
        PublishedTrack unread = new(s_name), read = new(new(["live"], "other"));
        (MoqtSession subscriber, MoqtSession publisher) = await ConnectAsync();
        Subscription first = await SubscribeAsync(unread, subscriber, publisher), second = await SubscribeAsync(read, subscriber, publisher);
        await WriteAsync(unread.StartGroup(), Large, Large);
        await NextAsync(first.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel));

        await using IAsyncEnumerator<SubgroupReader> groups = second.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        for (int i = 0; i < 3; i++)
        {
            GroupWriter group = read.StartGroup();
            await WriteAsync(group, Large, Large);
            Assert.Equal((group.Id, 2), await ReadAsync(await NextAsync(groups)));
        }
    }

    /// <summary>Writes the last objects of a group.</summary>
    private static async Task WriteAsync(GroupWriter group, params int[] lengths)
    {
        foreach (int length in lengths)
        {
            await group.WriteAsync(new byte[length], Cancel);
        }

        await group.DisposeAsync();
    }

    private static async Task<SubgroupReader> NextAsync(IAsyncEnumerator<SubgroupReader> groups)
    {
        Assert.True(await groups.MoveNextAsync().AsTask().WaitAsync(s_limit, Cancel));
        return groups.Current;
    }

    private static async Task<(ulong Group, int Objects)> ReadAsync(SubgroupReader reader)
    {
        int count = 0;
        while (await reader.ReadAsync().AsTask().WaitAsync(s_limit, Cancel)) // The next call passes over the payload.
        {
            count++;
        }

        return (reader.Header.GroupId, count);
    }

    private async Task<Subscription> SubscribeAsync(PublishedTrack track, MessageParameters? wishes = null, int draft = 22)
    {
        (MoqtSession subscriber, MoqtSession publisher) = await ConnectAsync(draft);
        return await SubscribeAsync(track, subscriber, publisher, wishes);
    }

    private static async Task<Subscription> SubscribeAsync(PublishedTrack track, MoqtSession subscriber, MoqtSession publisher, MessageParameters? wishes = null)
    {
        Task<Subscription> subscribing = subscriber.RequestTrackAsync(track.Name, wishes ?? new(), Cancel);
        await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(track);
        return await subscribing;
    }

    private async Task<(MoqtSession Subscriber, MoqtSession Publisher)> ConnectAsync(int draft = 22)
    {
        (InMemoryConnection client, _connection) = InMemoryConnection.CreatePair(draft);
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel);
        MoqtSession publisher = await MoqtSession.StartAsync(_connection, isServer: true, new(), Cancel, new() { Time = _time });
        return (await connecting, publisher);
    }
}
