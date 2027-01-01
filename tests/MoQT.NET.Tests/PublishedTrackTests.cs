using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

// Drafts 18 and 22. The publisher is the client, and offers its track to one or two servers.
public class PublishedTrackTests
{
    private static readonly TrackName s_name = new(["live", "room-1"], "chat");

    private readonly TestClock _time = new();
    private InMemoryConnection? _publisher;

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Section "Group IDs": they "SHOULD [...] increase with time". Section "Subgroup Header": a FIN then tells which object is the group's last.
    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    public async Task Everyone_gets_every_object(int draft)
    {
        long start = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var track = new PublishedTrack(s_name) { Priority = 7 };
        Subscription[] subscriptions = [await SubscribeAsync(track, draft), await SubscribeAsync(track, draft)];
        byte[] payload = [1];

        await using (GroupWriter group = track.StartGroup())
        {
            await group.WriteAsync(payload, Cancel);
            payload[0] = 2; // The first object is a copy.
            await group.WriteAsync(payload, Cancel);
        }

        await using (GroupWriter group = track.StartGroup())
        {
            await group.WriteAsync(default, Cancel);
        }

        foreach (Subscription subscription in subscriptions)
        {
            SubgroupReader[] groups = await subscription.ReadSubgroupsAsync(Cancel).Take(2).OrderBy(group => group.Header.GroupId).ToArrayAsync(Cancel);
            Assert.InRange(groups[0].Header.GroupId, (ulong)start, (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            Assert.Equal(groups[0].Header.GroupId + 1, groups[1].Header.GroupId);
            Assert.All(groups, group => Assert.Equal((0ul, (byte?)7, true, true), (group.Header.SubgroupId, group.Header.Priority, group.Header.StartsSubgroup, group.Header.EndsGroup)));
            Assert.Equal(["0:01", "1:02"], await ReadAsync(groups[0]));
            Assert.Equal(["0:"], await ReadAsync(groups[1]));
        }
    }

    // Drafts 18, 22 and 23, section "Subgroup Header": each part has a stream of its own. Section "Object Status": 0x3 has the first number that the group doesn't have.
    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    [InlineData(23)]
    public async Task A_group_can_be_split_into_subgroups(int draft)
    {
        var track = new PublishedTrack(s_name) { Priority = 7 };
        Subscription subscription = await SubscribeAsync(track, draft);
        await using (GroupWriter group = track.StartGroup())
        {
            SubgroupWriter extra = group.StartSubgroup(priority: 200), equal = group.StartSubgroup();
            await group.WriteAsync(new byte[] { 0 }, Cancel);
            await extra.WriteAsync(new byte[] { 1 }, Cancel);
            await group.WriteAsync(new byte[] { 2 }, Cancel);
            await equal.WriteAsync(new byte[] { 3 }, Cancel);
            await extra.WriteAsync(new byte[] { 4 }, Cancel);
        }

        SubgroupReader[] parts = await subscription.ReadSubgroupsAsync(Cancel).Take(3).OrderBy(part => part.Subgroup).ToArrayAsync(Cancel);

        Assert.Equal([(0ul, (byte?)7), (1ul, (byte?)200), (2ul, (byte?)7)], parts.Select(part => (part.Subgroup, part.Header.Priority)));
        Assert.All(parts, part => Assert.Equal((parts[0].Group, true, false), (part.Group, part.Header.StartsSubgroup, part.Header.EndsGroup)));
        Assert.Equal(["0:00", "2:02"], await ReadAsync(parts[0]));
        Assert.Equal((5ul, ObjectStatus.EndOfGroup), (parts[0].ObjectId, parts[0].Status));
        Assert.Equal(["1:01", "4:04"], await ReadAsync(parts[1]));
        Assert.Equal(["3:03"], await ReadAsync(parts[2]));
    }

    // Section "Subgroup Header": FIRST_OBJECT means "the first object published in the subgroup by the original publisher".
    [Fact]
    public async Task A_late_subscriber_hears_which_subgroups_it_gets_from_their_start()
    {
        var track = new PublishedTrack(s_name);
        GroupWriter group = track.StartGroup();
        SubgroupWriter early = group.StartSubgroup(), late = group.StartSubgroup();
        await group.WriteAsync(new byte[] { 0 }, Cancel);
        await early.WriteAsync(new byte[] { 1 }, Cancel);
        Subscription subscription = await SubscribeAsync(track);
        await early.WriteAsync(new byte[] { 2 }, Cancel);
        await late.WriteAsync(new byte[] { 3 }, Cancel);
        await group.DisposeAsync(); // It hears of the group's end, though it has none of the objects on that stream.

        SubgroupReader[] parts = await subscription.ReadSubgroupsAsync(Cancel).Take(3).OrderBy(part => part.Subgroup).ToArrayAsync(Cancel);

        Assert.Equal([false, false, true], parts.Select(part => part.Header.StartsSubgroup));
        Assert.Empty(await ReadAsync(parts[0]));
        Assert.Equal((4ul, ObjectStatus.EndOfGroup), (parts[0].ObjectId, parts[0].Status));
        Assert.Equal(["2:02"], await ReadAsync(parts[1]));
        Assert.Equal(["3:03"], await ReadAsync(parts[2]));
    }

    [Fact]
    public async Task Subgroups_live_within_their_group()
    {
        var track = new PublishedTrack(s_name);
        Subscription subscription = await SubscribeAsync(track);
        await using (GroupWriter empty = track.StartGroup())
        {
            empty.StartSubgroup(); // Nothing is sent for this.
        }

        GroupWriter group = track.StartGroup();
        SubgroupWriter ended = group.StartSubgroup(), open = group.StartSubgroup();
        await ended.WriteAsync(new byte[] { 0 }, Cancel);
        await ended.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await ended.WriteAsync(new byte[] { 1 }, Cancel));
        Assert.Throws<InvalidOperationException>(() => group.StartSubgroup()); // Even if the group's own stream has nothing yet.
        await open.WriteAsync(new byte[] { 1 }, Cancel);
        await group.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await open.WriteAsync(new byte[] { 2 }, Cancel));
        Assert.Throws<ObjectDisposedException>(() => group.StartSubgroup());

        Task ending = track.DisposeAsync().AsTask(); // Which waits until all of it has been read.
        List<(ulong, ulong, ulong)> objects = await new SubscribedTrack(subscription).Select(item => (item.Group, item.Id, item.Subgroup)).ToListAsync(Cancel);
        await ending;
        Assert.Equal([(group.Id, 0ul, 1ul), (group.Id, 1ul, 2ul)], objects.Order());
        Assert.Throws<ObjectDisposedException>(() => track.StartGroup());
    }

    // Section "Group IDs": they go up over time, so an application expects its groups in that order.
    [Fact]
    public async Task Short_groups_arrive_in_the_order_in_which_they_were_written()
    {
        var track = new PublishedTrack(s_name);
        Subscription subscription = await SubscribeAsync(track);
        for (int i = 0; i < 500; i++)
        {
            await using GroupWriter group = track.StartGroup();
            await group.WriteAsync(default, Cancel);
        }

        ulong[] groups = await subscription.ReadSubgroupsAsync(Cancel).Take(500).Select(group => group.Header.GroupId).ToArrayAsync(Cancel);

        Assert.Equal(groups.Order(), groups);
    }

    // Section "Subscriptions": "A publisher MUST send exactly one SUBSCRIBE_OK or REQUEST_ERROR".
    [Fact]
    public async Task An_application_answers_everyone_who_asks_for_a_track()
    {
        (MoqtSession subscriber, MoqtSession publisher) = await ConnectAsync();
        var published = new PublishedTrack(s_name);
        Task answering = AnswerAsync();

        SubscribedTrack track = await subscriber.SubscribeAsync(s_name, cancellationToken: Cancel);
        RequestException refusal = await Assert.ThrowsAsync<RequestException>(() => subscriber.SubscribeAsync(new(["live"], "other"), cancellationToken: Cancel));
        Assert.Equal(RequestError.DoesNotExist, refusal.Error);
        Assert.Contains("no such chat", refusal.Message);

        Assert.True(published.HasSubscribers);
        await using GroupWriter group = published.StartGroup();
        await group.WriteAsync(new byte[] { 1 }, Cancel);
        Assert.Equal(1, (await track.FirstAsync(Cancel)).Payload.Span[0]);

        await track.DisposeAsync();
        await Wait.UntilAsync(() => !published.HasSubscribers);
        await subscriber.DisposeAsync();
        await answering.WaitAsync(TimeSpan.FromSeconds(30), Cancel);

        async Task AnswerAsync()
        {
            await foreach (SubscribeRequest request in publisher.ReadRequestsAsync(Cancel))
            {
                await (request.Track == s_name ? request.AcceptAsync(published) : request.RejectAsync(RequestError.DoesNotExist, "no such chat"));
                await Assert.ThrowsAsync<InvalidOperationException>(() => request.AcceptAsync(published));
                await Assert.ThrowsAsync<InvalidOperationException>(() => request.RejectAsync(RequestError.DoesNotExist));
            }
        }
    }

    // Section "Request Cancellation and Rejection": whoever asked can leave at any time. That mustn't end the loop that serves everybody.
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task Answering_someone_who_has_left_does_nothing(bool accepts, bool isSessionLost)
    {
        (MoqtSession subscriber, MoqtSession publisher) = await ConnectAsync();
        var published = new PublishedTrack(s_name);
        using var leaving = new CancellationTokenSource();
        Task<SubscribedTrack> subscribing = subscriber.SubscribeAsync(s_name, cancellationToken: leaving.Token);
        await using IAsyncEnumerator<SubscribeRequest> requests = publisher.ReadRequestsAsync(Cancel).GetAsyncEnumerator(Cancel);
        Assert.True(await requests.MoveNextAsync());
        await (isSessionLost ? subscriber.DisposeAsync().AsTask() : leaving.CancelAsync());
        await Assert.ThrowsAnyAsync<Exception>(() => subscribing);
        await (isSessionLost ? publisher.Closed : Task.CompletedTask);

        await (accepts ? requests.Current.AcceptAsync(published) : requests.Current.RejectAsync(RequestError.DoesNotExist));

        await Wait.UntilAsync(() => !published.HasSubscribers);
        if (!isSessionLost)
        {
            Task<SubscribedTrack> next = subscriber.SubscribeAsync(s_name, cancellationToken: Cancel);
            Assert.True(await requests.MoveNextAsync());
            await requests.Current.AcceptAsync(published);
            await next;
        }
    }

    // The same goes for a publisher that offers a track and leaves.
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task Answering_an_offer_never_fails_because_the_publisher_has_left(bool accepts, bool isSessionLost)
    {
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync();
        using var leaving = new CancellationTokenSource();
        Task publishing = publisher.PublishAsync(new PublishedTrack(s_name), leaving.Token);
        PublishRequest offer = await subscriber.ReadOffersAsync(Cancel).FirstAsync(Cancel);
        await (isSessionLost ? publisher.DisposeAsync().AsTask() : leaving.CancelAsync());
        await Assert.ThrowsAnyAsync<Exception>(() => publishing);
        await (isSessionLost ? subscriber.Closed : Task.CompletedTask);

        if (accepts)
        {
            SubscribedTrack track = await offer.AcceptAsync(Delivery.Live(TimeSpan.FromSeconds(1)));
            await Assert.ThrowsAnyAsync<MoqtException>(() => track.CountAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        }
        else
        {
            await offer.RejectAsync();
        }

        Assert.Equal(isSessionLost, subscriber.Closed.IsCompleted);
    }

    // Section "GOAWAY": it "does not impact subscription state", but there are no new requests. GOING_AWAY is 0x6.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_offer_that_came_before_a_goodbye_can_still_be_accepted(bool isFromPublisher)
    {
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync();
        await using var track = new PublishedTrack(s_name);
        Task publishing = publisher.PublishAsync(track, Cancel);
        PublishRequest offer = await subscriber.ReadOffersAsync(Cancel).FirstAsync(Cancel);
        (MoqtSession leaving, MoqtSession told) = isFromPublisher ? (publisher, subscriber) : (subscriber, publisher);

        Task goodbye = leaving.GoAwayAsync();
        await told.GoingAway.WaitAsync(Cancel);

        await using SubscribedTrack subscribed = await offer.AcceptAsync();
        await publishing;
        await track.StartGroup().WriteAsync(new byte[] { 1 }, Cancel);
        Assert.Equal(1, (await subscribed.FirstAsync(Cancel)).Payload.Span[0]);
        Assert.Equal(RequestError.GoingAway, (await Assert.ThrowsAsync<RequestException>(() => told.SubscribeAsync(new(["a"], "b"), cancellationToken: Cancel))).Error);
        Assert.False(goodbye.IsCompleted);
        await told.DisposeAsync();
        await goodbye.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    [Fact]
    public async Task A_request_for_a_track_that_has_just_ended_can_still_be_rejected()
    {
        (MoqtSession subscriber, MoqtSession publisher) = await ConnectAsync();
        var published = new PublishedTrack(s_name);
        await published.DisposeAsync();
        Task<SubscribedTrack> subscribing = subscriber.SubscribeAsync(s_name, cancellationToken: Cancel);
        SubscribeRequest request = await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel);

        await Assert.ThrowsAsync<ObjectDisposedException>(() => request.AcceptAsync(published));
        await request.RejectAsync(RequestError.DoesNotExist);

        await Assert.ThrowsAsync<RequestException>(() => subscribing);
    }

    // Section "Object Datagram": END_OF_GROUP says that there is nothing more in the group.
    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    public async Task An_object_can_go_to_everyone_in_a_datagram(int draft)
    {
        var track = new PublishedTrack(s_name);
        await using GroupWriter group = track.StartGroup();
        Assert.True(track.TrySendDatagram(default)); // Nobody misses it.
        ChannelReader<ObjectDatagram>[] subscribers = [(await SubscribeAsync(track, draft)).ReadDatagrams(), (await SubscribeAsync(track, draft)).ReadDatagrams()];

        Assert.True(track.TrySendDatagram(new byte[] { 1 }));
        Assert.False(track.TrySendDatagram(new byte[2000]));
        Assert.True(track.TrySendDatagram(new byte[] { 2 }));

        foreach (ChannelReader<ObjectDatagram> subscriber in subscribers)
        {
            foreach (byte expected in new byte[] { 1, 2 })
            {
                ObjectDatagram datagram = await subscriber.ReadAsync(Cancel);
                Assert.Equal((group.Id + (expected * 2ul), 0ul, true), (datagram.GroupId, datagram.ObjectId, datagram.EndsGroup));
                Assert.Equal([expected], datagram.Payload.ToArray());
            }
        }

        await track.DisposeAsync();
        Assert.Throws<ObjectDisposedException>(() => track.TrySendDatagram(default));
    }

    // Section "Pausing Subscriptions"
    [Fact]
    public async Task A_subscriber_that_wants_no_datagram_doesnt_keep_the_others_from_it()
    {
        var track = new PublishedTrack(s_name);
        Subscription paused = await SubscribeAsync(track);
        ChannelReader<ObjectDatagram> other = (await SubscribeAsync(track)).ReadDatagrams();
        await paused.UpdateAsync(new() { Forward = false });

        Assert.False(track.TrySendDatagram(new byte[] { 1 }));

        Assert.Equal([1], (await other.ReadAsync(Cancel)).Payload.ToArray());
        Assert.Equal(0, paused.ReadDatagrams().Count);
    }

    // Section "PUBLISH": it has the largest object so far. Section "Subgroup Header": the FIRST_OBJECT bit is only for the start of a subgroup.
    [Fact]
    public async Task A_late_subscriber_starts_with_the_next_object()
    {
        var track = new PublishedTrack(s_name, Delivery.Live(TimeSpan.FromSeconds(30)));
        await using GroupWriter group = track.StartGroup();
        await group.WriteAsync(new byte[] { 1 }, Cancel);

        Subscription subscription = await SubscribeAsync(track);
        await group.WriteAsync(new byte[] { 2 }, Cancel);
        await group.DisposeAsync();

        SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        Assert.False(reader.Header.StartsSubgroup);
        Assert.Equal(new Location(reader.Header.GroupId, 0), subscription.Answer.Parameters.LargestObject);
        Assert.Equal(TimeSpan.FromSeconds(30), subscription.Timeouts.ForObject());
        Assert.Equal(["1:02"], await ReadAsync(reader));
    }

    // Section "Objects": the numbers in a group go up in the order in which the publisher sends them.
    [Fact]
    public async Task Several_threads_can_write_at_once()
    {
        var track = new PublishedTrack(s_name);
        Subscription subscription = await SubscribeAsync(track);
        await using (GroupWriter first = track.StartGroup())
        await using (GroupWriter second = track.StartGroup())
        {
            await Task.WhenAll(new[] { first, first, second, second }.Select(group => Task.Run(
                async () =>
                {
                    for (int i = 0; i < 200; i++)
                    {
                        await group.WriteAsync(default, Cancel);
                    }
                },
                Cancel)));
        }

        SubgroupReader[] groups = await subscription.ReadSubgroupsAsync(Cancel).Take(2).ToArrayAsync(Cancel);
        foreach (SubgroupReader group in groups)
        {
            Assert.Equal(Enumerable.Range(0, 400).Select(id => $"{id}:"), await ReadAsync(group).WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        }
    }

    [Fact]
    public async Task An_objects_memory_is_only_used_again_when_everyone_has_it()
    {
        var track = new PublishedTrack(s_name);
        Subscription fast = await SubscribeAsync(track), slow = await SubscribeAsync(track);
        GroupWriter group = track.StartGroup();
        byte[] payload = new byte[1000]; // Which soon fills the stream of the slow one.
        SubgroupReader? reader = null;
        for (int i = 0; i < 200; i++)
        {
            Array.Fill(payload, (byte)i);
            await group.WriteAsync(payload, Cancel);
            reader ??= await fast.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
            Assert.True(await reader.ReadAsync());
        }

        await group.DisposeAsync();

        Assert.Equal(Enumerable.Range(0, 200).Select(i => $"{i}:{i:X2}"), (await ReadGroupAsync(slow)).Select(read => read[..(read.IndexOf(':') + 3)]));
    }

    [Theory]
    [InlineData("stops one group")]
    [InlineData("ends the subscription")]
    [InlineData("loses the connection")]
    public async Task One_subscriber_doesnt_disturb_the_others(string whatItDoes)
    {
        var track = new PublishedTrack(s_name);
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync();
        Subscription leaving = await SubscribeAsync(track, publisher, subscriber);
        Subscription early = await SubscribeAsync(track);
        GroupWriter group = track.StartGroup();
        await group.WriteAsync(new byte[] { 1 }, Cancel);
        SubgroupReader stopped = await leaving.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        await group.WriteAsync(new byte[5 << 20], Cancel); // Which is on its way when the first subscriber goes.

        Task gone = whatItDoes switch
        {
            "stops one group" => Task.Run(stopped.Cancel, Cancel),
            "ends the subscription" => Task.Run(leaving.Cancel, Cancel),
            _ => subscriber.DisposeAsync().AsTask(),
        };
        Subscription late = await SubscribeAsync(track);
        Task<string[]>[] reading = [ReadGroupAsync(early), ReadGroupAsync(late)];
        await group.WriteAsync(new byte[] { 3 }, Cancel);
        await group.WriteAsync(new byte[5 << 20], Cancel);
        await group.WriteAsync(new byte[] { 5 }, Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        await group.DisposeAsync();

        Assert.Equal(["0:01", "1:00000000", "2:03", "3:00000000", "4:05"], await reading[0]);
        Assert.Equal(["2:03", "3:00000000", "4:05"], await reading[1]);
        await gone;
        await track.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    // Section "PUBLISH_DONE": the publisher closes the streams first. TRACK_ENDED is 0x2.
    [Fact]
    public async Task Disposing_of_a_track_ends_it_when_everything_has_arrived()
    {
        var track = new PublishedTrack(s_name);
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync();
        Subscription subscription = await SubscribeAsync(track, publisher, subscriber);
        Subscription slower = await SubscribeAsync(track);
        GroupWriter group = track.StartGroup();
        await group.WriteAsync(new byte[9 << 20], Cancel);
        Task waiting = group.WriteAsync(default, Cancel).AsTask();

        Task ending = track.DisposeAsync().AsTask();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => waiting.WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        Assert.Throws<ObjectDisposedException>(track.StartGroup);
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await group.WriteAsync(default, Cancel));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => publisher.PublishAsync(track, Cancel));
        foreach (Subscription one in new[] { subscription, slower }) // They don't wait for each other.
        {
            Assert.False(ending.IsCompleted);
            Assert.False(one.Done.IsCompleted);
            Assert.Equal(["0:00000000"], await ReadGroupAsync(one));
            Assert.Equal(PublishDoneStatus.TrackEnded, (await one.Done.WaitAsync(TimeSpan.FromSeconds(30), Cancel))?.Status);
        }

        await ending.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_offer_can_be_answered_after_the_track_has_ended(bool isAccepted)
    {
        var track = new PublishedTrack(s_name);
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync();
        Task publishing = publisher.PublishAsync(track, Cancel);
        await track.StartGroup().WriteAsync(new byte[] { 1 }, Cancel);

        Task ending = track.DisposeAsync().AsTask();

        PublishRequest offer = await subscriber.ReadOffersAsync(Cancel).FirstAsync(Cancel);
        Assert.False(ending.IsCompleted);
        if (isAccepted)
        {
            Subscription subscription = await offer.TakeAsync(new());
            await publishing;
            Assert.Equal(["0:01"], await ReadGroupAsync(subscription));
            Assert.Equal(PublishDoneStatus.TrackEnded, (await subscription.Done.WaitAsync(TimeSpan.FromSeconds(30), Cancel))?.Status);
        }
        else
        {
            await offer.RejectAsync(RequestError.Uninterested, "No.");
            await Assert.ThrowsAsync<RequestException>(() => publishing);
        }

        await ending.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    // A complete track waits for a subscriber that is slow, and a live one doesn't.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Only_a_complete_track_waits_for_a_slow_subscriber(bool isLive)
    {
        var track = new PublishedTrack(s_name, isLive ? Delivery.Live(TimeSpan.FromSeconds(2)) : null);
        Subscription subscription = await SubscribeAsync(track);
        GroupWriter group = track.StartGroup();
        byte[] payload = new byte[3 << 20];
        for (int i = 0; i < 3; i++)
        {
            await group.WriteAsync(payload, Cancel);
        }

        using var giveUp = new CancellationTokenSource();
        Task cancelled = group.WriteAsync(payload, giveUp.Token).AsTask();
        Assert.Equal(isLive, cancelled.IsCompleted);
        await giveUp.CancelAsync();
        Assert.Equal(!isLive, await Record.ExceptionAsync(() => cancelled) is OperationCanceledException);
        Task writing = group.WriteAsync(new byte[] { 5 }, Cancel).AsTask();
        Assert.Equal(isLive, writing.IsCompleted);

        if (isLive)
        {
            subscription.Cancel();
        }
        else
        {
            Task<string[]> reading = ReadAsync(await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel));
            await writing.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
            await group.DisposeAsync();
            Assert.Equal("3:05", (await reading)[^1]);
        }
    }

    // Each of them takes memory while it waits, even without a payload.
    [Theory]
    [InlineData(1, 100_000)] // 100 bytes for each object.
    [InlineData(5_000, 1)] // 2 KiB for each group.
    public async Task Small_objects_have_to_wait_too(int groups, int objects)
    {
        var track = new PublishedTrack(s_name);
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync(draft: 18);
        Task publishing = publisher.PublishAsync(track, Cancel);
        int written = 0;

        Task writing = WriteAsync();

        Assert.InRange(written, groups * objects / 2, (groups * objects) - 1);
        await (await subscriber.ReadOffersAsync(Cancel).FirstAsync(Cancel)).TakeAsync(new() { Forward = false }); // Which drops what waits.
        await publishing;
        await writing.WaitAsync(TimeSpan.FromSeconds(30), Cancel);

        async Task WriteAsync()
        {
            for (int i = 0; i < groups; i++)
            {
                await using GroupWriter group = track.StartGroup();
                for (int j = 0; j < objects; j++)
                {
                    await group.WriteAsync(default, Cancel);
                    written++;
                }
            }
        }
    }

    // Section "Delivery Timeouts and Data Reliability": publishers "can, at their discretion, discontinue forwarding Objects before either timeout occurs".
    // DELIVERY_TIMEOUT is 0x2.
    [Theory]
    [InlineData(false)]
    [InlineData(true)] // The offer has no answer yet.
    public async Task A_live_track_gives_up_its_oldest_groups_when_too_much_waits(bool answersLate)
    {
        var track = new PublishedTrack(s_name, Delivery.Live(TimeSpan.FromSeconds(30)));
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync();
        Task publishing = publisher.PublishAsync(track, Cancel);
        PublishRequest offer = await subscriber.ReadOffersAsync(Cancel).FirstAsync(Cancel);
        Subscription? subscription = answersLate ? null : await offer.TakeAsync(new());
        var written = new List<ulong>();
        for (int i = 0; i < 20; i++)
        {
            await using GroupWriter group = track.StartGroup();
            await group.WriteAsync(new byte[1 << 20], Cancel);
            written.Add(group.Id);
        }

        subscription ??= await offer.TakeAsync(new());
        await publishing;
        HashSet<ulong> missing = [.. written[^8..]]; // These are 8 MiB.
        int arrived = 0;
        await foreach (SubgroupReader reader in subscription.ReadSubgroupsAsync(Cancel))
        {
            try
            {
                Assert.Equal(["0:00000000"], await ReadAsync(reader).WaitAsync(TimeSpan.FromSeconds(30), Cancel));
                arrived++;
                missing.Remove(reader.Header.GroupId);
                if (missing.Count == 0)
                {
                    break;
                }
            }
            catch (QuicException e)
            {
                Assert.Equal(0x2ul, e.ErrorCode);
            }
        }

        Assert.Empty(missing);
        Assert.InRange(arrived, 8, written.Count - 1); // On a busy machine, a few of the others arrive before they are given up.
    }

    // Section "Delivery Timeouts and Data Reliability", as above. Nothing is sent before the offer has an answer, so all of it waits.
    [Theory]
    [InlineData(700_000, 6, 1)]
    [InlineData(250_000, 3, 0)] // Not even the newest of the others takes the place of an important one.
    public async Task The_least_important_subgroups_are_given_up_first(int limit, int important, int others)
    {
        var track = new PublishedTrack(s_name, Delivery.Live(TimeSpan.FromSeconds(30))) { MaxSubscriberBuffer = limit };
        var groups = new List<ulong>();
        MoqtObject[] objects = await WriteBeforeTheAnswerAsync(track, async () =>
        {
            for (int i = 0; i < 6; i++)
            {
                await using GroupWriter group = track.StartGroup();
                SubgroupWriter extra = group.StartSubgroup(priority: 200);
                await group.WriteAsync(new byte[100_000], Cancel);
                await extra.WriteAsync(new byte[100_000], Cancel);
                groups.Add(group.Id);
            }
        });

        Assert.Equal(groups[^important..], objects.Where(item => item.Subgroup == 0).Select(item => item.Group).Order());
        Assert.Equal(groups[^others..], objects.Where(item => item.Subgroup == 1).Select(item => item.Group).Order());
    }

    // The less important parts of a group usually need the more important ones.
    [Fact]
    public async Task Less_important_subgroups_go_with_the_one_that_is_given_up()
    {
        var track = new PublishedTrack(s_name, Delivery.Live(TimeSpan.FromSeconds(30))) { MaxSubscriberBuffer = 150_000 };
        MoqtObject[] objects = await WriteBeforeTheAnswerAsync(track, async () =>
        {
            await using GroupWriter group = track.StartGroup(), next = track.StartGroup();
            SubgroupWriter equal = group.StartSubgroup(priority: 150), large = group.StartSubgroup(priority: 150), less = group.StartSubgroup(priority: 200);
            SubgroupWriter other = next.StartSubgroup(priority: 200);
            await equal.WriteAsync(new byte[1], Cancel);
            await large.WriteAsync(new byte[100_000], Cancel);
            await large.WriteAsync(new byte[100_000], Cancel);
            await group.WriteAsync(new byte[60_000], Cancel);
            await group.WriteAsync(new byte[1], Cancel); // Now it's too much.

            await less.WriteAsync(new byte[1], Cancel); // It hasn't had any object before.
            await large.WriteAsync(new byte[1], Cancel);
            await equal.WriteAsync(new byte[1], Cancel);
            await other.WriteAsync(new byte[1], Cancel);
        });

        Assert.Equal([(0ul, 3ul), (0ul, 4ul), (1ul, 0ul), (1ul, 7ul), (1ul, 0ul)], objects.OrderBy(item => (item.Group, item.Subgroup, item.Id)).Select(item => (item.Subgroup, item.Id)));
    }

    // Like a key frame, without which the rest of its group is useless.
    [Theory]
    [InlineData(256 << 10, 300_000, 10)]
    [InlineData(1, 100_000, 1)]
    public async Task An_object_over_the_limit_of_a_live_track_isnt_given_up_for_what_follows(int limit, int large, int following)
    {
        var track = new PublishedTrack(s_name, Delivery.Live(TimeSpan.FromSeconds(30))) { MaxSubscriberBuffer = limit };
        Subscription subscription = await SubscribeAsync(track);
        await using (GroupWriter group = track.StartGroup())
        {
            await group.WriteAsync(new byte[large], Cancel);
            for (int i = 0; i < following; i++)
            {
                await group.WriteAsync(new byte[] { 1 }, Cancel);
            }
        }

        string[] arrived = await ReadGroupAsync(subscription);
        Assert.Equal(["0:00000000", .. Enumerable.Range(1, following).Select(id => $"{id}:01")], arrived);
    }

    [Fact]
    public async Task The_newest_group_arrives_even_with_the_smallest_limit()
    {
        var track = new PublishedTrack(s_name, Delivery.Live(TimeSpan.FromSeconds(30))) { MaxSubscriberBuffer = 1 };
        Subscription subscription = await SubscribeAsync(track);
        ulong newest = 0;
        for (int i = 0; i < 100; i++)
        {
            await using GroupWriter group = track.StartGroup();
            await group.WriteAsync(new byte[100_000], Cancel);
            newest = group.Id;
        }

        SubgroupReader last = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(group => group.Header.GroupId == newest, Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        Assert.Equal(["0:00000000"], await ReadAsync(last));
    }

    [Fact]
    public async Task What_comes_after_a_group_that_was_given_up_arrives()
    {
        var track = new PublishedTrack(s_name, Delivery.Live(TimeSpan.FromSeconds(30)));
        Subscription subscription = await SubscribeAsync(track);
        GroupWriter group = track.StartGroup();
        for (int i = 0; i < 20; i++)
        {
            await group.WriteAsync(new byte[1 << 20], Cancel);
        }

        GroupWriter next = track.StartGroup();
        await next.WriteAsync(new byte[] { 1 }, Cancel);
        await next.DisposeAsync();

        await foreach (SubgroupReader reader in subscription.ReadSubgroupsAsync(Cancel))
        {
            if (reader.Header.GroupId == next.Id)
            {
                Assert.Equal(["0:01"], await ReadAsync(reader));
                break;
            }

            Assert.Equal(0x2ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(reader))).ErrorCode);
        }
    }

    // Section "Delivery Timeouts and Data Reliability": it can be ended "with error `TOO_FAR_BEHIND`", which is 0x5.
    [Theory]
    [InlineData(0)]
    [InlineData(10_000)] // Taking a little isn't enough.
    public async Task A_subscriber_that_takes_too_little_is_cut_off(int taking)
    {
        var track = new PublishedTrack(s_name) { Time = _time };
        Subscription stuck = await SubscribeAsync(track);
        for (int i = 0; i < 5; i++)
        {
            await SubscribeAsync(track); // More that are stuck. All are cut off at the same time.
        }

        GroupWriter group = track.StartGroup();
        await group.WriteAsync(new byte[9 << 20], Cancel);
        SubgroupReader reader = await stuck.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        await reader.ReadAsync();
        for (int taken = 0; taken < taking;)
        {
            taken += await reader.ReadPayloadAsync(new byte[taking - taken]);
        }

        Subscription healthy = await SubscribeAsync(track); // It only gets what comes from here on.

        Task writing = group.WriteAsync(new byte[] { 1 }, Cancel).AsTask();
        _time.Advance(TimeSpan.FromSeconds(9.9));
        Assert.False(writing.IsCompleted);
        _time.Advance(TimeSpan.FromSeconds(0.1));

        await writing.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        Task<string[]> reading = ReadGroupAsync(healthy);
        await track.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        Assert.Equal((PublishDoneStatus)0x5, (await stuck.Done.WaitAsync(TimeSpan.FromSeconds(30), Cancel))?.Status);
        Assert.Equal(["1:01"], await reading);
    }

    [Fact]
    public async Task A_subscriber_that_is_slow_but_steady_gets_everything()
    {
        var track = new PublishedTrack(s_name) { Time = _time };
        Subscription subscription = await SubscribeAsync(track);
        await using (GroupWriter group = track.StartGroup())
        {
            await group.WriteAsync(new byte[2_000_000], Cancel);
        }

        Task ending = track.DisposeAsync().AsTask();
        await ReadSteadilyAsync(subscription); // For three minutes in all.

        await ending.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        Assert.Equal(PublishDoneStatus.TrackEnded, (await subscription.Done.WaitAsync(Cancel))?.Status);
    }

    [Fact]
    public async Task A_subscriber_that_holds_nobody_up_can_take_its_time()
    {
        var track = new PublishedTrack(s_name) { Time = _time };
        Subscription subscription = await SubscribeAsync(track);
        await using (GroupWriter group = track.StartGroup())
        {
            await group.WriteAsync(new byte[1_000_000], Cancel);
        }

        _time.Advance(TimeSpan.FromMinutes(1));

        Assert.Equal(["0:00000000"], await ReadGroupAsync(subscription));
    }

    [Fact]
    public async Task A_track_can_ask_more_of_its_subscribers()
    {
        var track = new PublishedTrack(s_name) { MinSubscriberBytes = 100 << 20, Time = _time };
        Subscription subscription = await SubscribeAsync(track);
        await using (GroupWriter group = track.StartGroup())
        {
            await group.WriteAsync(new byte[2_000_000], Cancel);
        }

        Task ending = track.DisposeAsync().AsTask();
        await Assert.ThrowsAsync<QuicException>(() => ReadSteadilyAsync(subscription)); // Which is enough without this.

        await ending.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        Assert.Equal(PublishDoneStatus.TooFarBehind, (await subscription.Done.WaitAsync(TimeSpan.FromSeconds(30), Cancel))?.Status);
    }

    [Fact]
    public async Task A_track_can_hold_less_and_wait_for_ever()
    {
        var track = new PublishedTrack(s_name) { MaxSubscriberBuffer = 100_000, SubscriberTimeout = Timeout.InfiniteTimeSpan, Time = _time };
        Subscription subscription = await SubscribeAsync(track);
        GroupWriter group = track.StartGroup();
        await group.WriteAsync(new byte[200_000], Cancel); // Of which 64 KiB are under way.

        Task waiting = group.WriteAsync(new byte[] { 1 }, Cancel).AsTask();
        _time.Advance(TimeSpan.FromDays(100));

        Assert.False(waiting.IsCompleted);
        subscription.Cancel();
        await waiting.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    [Theory]
    [InlineData(16, 1 << 20, false)] // The defaults, which are too small for these objects.
    [InlineData(16, 2 << 20, true)]
    [InlineData(0, 2 << 20, false)]
    public async Task A_track_uses_the_memory_of_its_objects_again(int buffers, int size, bool isUsedAgain)
    {
        var track = new PublishedTrack(s_name) { MaxRetainedBuffers = buffers, MaxRetainedBufferSize = size };
        Subscription subscription = await SubscribeAsync(track);
        byte[] payload = new byte[2 << 20];
        long allocated = 0;
        for (int i = 0; i < 10; i++)
        {
            await using GroupWriter group = track.StartGroup();
            long before = GC.GetAllocatedBytesForCurrentThread();
            ValueTask writing = group.WriteAsync(payload, Cancel);
            allocated += GC.GetAllocatedBytesForCurrentThread() - before;
            await writing;
            await group.DisposeAsync();
            await ReadGroupAsync(subscription);
        }

        Assert.Equal(isUsedAgain, allocated < 5 * payload.Length); // It can be too late for the next one now and then.
    }

    [Fact]
    public void Limits_have_defaults_and_are_checked()
    {
        var track = new PublishedTrack(s_name);
        Assert.Equal((TimeSpan.FromSeconds(10), 64 << 10, 8 << 20), (track.SubscriberTimeout, track.MinSubscriberBytes, track.MaxSubscriberBuffer));
        Assert.Equal((16, 1 << 20), (track.MaxRetainedBuffers, track.MaxRetainedBufferSize));
        Assert.Equal(0, track.MaxNewestGroupSize);
        Assert.Equal(GroupScheduling.OldestFirst, track.GroupScheduling);

        Assert.Throws<ArgumentOutOfRangeException>(() => new PublishedTrack(s_name) { SubscriberTimeout = TimeSpan.Zero });
        Assert.Throws<ArgumentOutOfRangeException>(() => new PublishedTrack(s_name) { SubscriberTimeout = TimeSpan.FromDays(25) });
        Assert.Throws<ArgumentOutOfRangeException>(() => new PublishedTrack(s_name) { MinSubscriberBytes = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new PublishedTrack(s_name) { MaxSubscriberBuffer = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new PublishedTrack(s_name) { GroupScheduling = (GroupScheduling)2 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new PublishedTrack(s_name) { MaxRetainedBuffers = -1 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new PublishedTrack(s_name) { MaxRetainedBufferSize = -1 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new PublishedTrack(s_name) { MaxNewestGroupSize = -1 });
    }

    // Section "Request Error Codes": TIMEOUT is 0x2.
    [Theory]
    [InlineData(9 << 20, false)]
    [InlineData(9 << 20, true)]
    [InlineData(0, true)]
    public async Task An_offer_that_nobody_answers_is_withdrawn_when_it_holds_up_the_track(int written, bool isEnding)
    {
        var track = new PublishedTrack(s_name) { Time = _time };
        (MoqtSession publisher, _) = await ConnectAsync();
        Task publishing = publisher.PublishAsync(track, Cancel);
        GroupWriter group = track.StartGroup();
        if (written > 0)
        {
            await group.WriteAsync(new byte[written], Cancel);
        }

        _time.Advance(TimeSpan.FromMinutes(1));
        Assert.False(publishing.IsCompleted); // So far, it doesn't.

        Task waiting = isEnding ? track.DisposeAsync().AsTask() : group.WriteAsync(new byte[] { 1 }, Cancel).AsTask();
        _time.Advance(TimeSpan.FromSeconds(10));

        await waiting.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        Assert.Equal((RequestError)0x2, (await Assert.ThrowsAsync<RequestException>(() => publishing.WaitAsync(TimeSpan.FromSeconds(30), Cancel))).Error);
    }

    [Fact]
    public async Task Subscribers_can_say_no_or_leave()
    {
        var track = new PublishedTrack(s_name);
        Subscription subscription = await SubscribeAsync(track);
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync();
        Task publishing = publisher.PublishAsync(track, Cancel);
        await (await subscriber.ReadOffersAsync(Cancel).FirstAsync(Cancel)).RejectAsync(RequestError.Uninterested, "No.");

        Assert.Equal(RequestError.Uninterested, (await Assert.ThrowsAsync<RequestException>(() => publishing)).Error);
        await using GroupWriter group = track.StartGroup();
        await group.WriteAsync(new byte[9 << 20], Cancel);
        Task waiting = group.WriteAsync(new byte[9 << 20], Cancel).AsTask();
        Assert.False(waiting.IsCompleted);
        subscription.Cancel();
        await waiting.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    [Fact]
    public async Task Nothing_can_be_added_to_a_group_that_has_ended()
    {
        var track = new PublishedTrack(s_name);
        Subscription subscription = await SubscribeAsync(track);
        GroupWriter group = track.StartGroup();
        await group.WriteAsync(new byte[9 << 20], Cancel);
        Task waiting = group.WriteAsync(new byte[] { 1 }, Cancel).AsTask();

        await group.DisposeAsync();

        Assert.Equal(["0:00000000"], await ReadGroupAsync(subscription));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => waiting.WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await group.WriteAsync(default, Cancel));
        await track.StartGroup().WriteAsync(new byte[] { 2 }, Cancel); // The object that wasn't sent doesn't take room.
        subscription.Cancel();
    }

    // Section "Session-Level Tracks and Namespaces": "The Application MUST NOT publish tracks or namespaces whose first field is `.session`."
    [Fact]
    public async Task Wrong_arguments_are_refused()
    {
        (MoqtSession publisher, _) = await ConnectAsync();

        Assert.Throws<ArgumentException>(() => new PublishedTrack(new([".session", "a"], "b")));
        Assert.Throws<ArgumentNullException>(() => new PublishedTrack(null!));
        Task publishing = publisher.PublishAsync(null!, Cancel);
        await Assert.ThrowsAsync<ArgumentNullException>(() => publishing);
        await new PublishedTrack(new(["a", ".session"], "b")).DisposeAsync();
    }

    private async Task<(MoqtSession Client, MoqtSession Server)> ConnectAsync(int draft = 22)
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair(draft);
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel);
        MoqtSession accepted = await MoqtSession.StartAsync(server, isServer: true, new(), Cancel);
        _publisher = client;
        return (await connecting, accepted);
    }

    private async Task<Subscription> SubscribeAsync(PublishedTrack track, int draft = 22)
    {
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync(draft);
        return await SubscribeAsync(track, publisher, subscriber);
    }

    private static async Task<Subscription> SubscribeAsync(PublishedTrack track, MoqtSession publisher, MoqtSession subscriber)
    {
        Task publishing = publisher.PublishAsync(track, Cancel);
        Subscription subscription = await (await subscriber.ReadOffersAsync(Cancel).FirstAsync(Cancel)).TakeAsync(new());
        await publishing;
        return subscription;
    }

    /// <summary>Reads a group of one large object and takes nine seconds for each 100,000 bytes, by the test's clock.</summary>
    private async Task ReadSteadilyAsync(Subscription subscription)
    {
        SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        await reader.ReadAsync();
        InMemoryStream stream = _publisher!.LastOpened!;
        byte[] buffer = new byte[100_000];
        for (int left = (int)reader.PayloadLength; left > 0;)
        {
            for (int taken = 0; taken < buffer.Length && left > 0;)
            {
                int count = await reader.ReadPayloadAsync(buffer.AsMemory(taken));
                (taken, left) = (taken + count, left - count);
            }

            // The publisher only knows what was taken once it can send more.
            await Wait.UntilAsync(() => stream.Unread > 32 << 10 || stream.Written > (int)reader.PayloadLength || stream.WritingEnded.IsCompleted);
            _time.Advance(TimeSpan.FromSeconds(9));
        }

        Assert.False(await reader.ReadAsync());
    }

    /// <summary>Accepts a live track only after <paramref name="writeAsync"/>, and then returns all that arrives.</summary>
    private async Task<MoqtObject[]> WriteBeforeTheAnswerAsync(PublishedTrack track, Func<Task> writeAsync)
    {
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync();
        Task publishing = publisher.PublishAsync(track, Cancel);
        PublishRequest offer = await subscriber.ReadOffersAsync(Cancel).FirstAsync(Cancel);
        await writeAsync();
        Subscription subscription = await offer.TakeAsync(new());
        await publishing;
        Task ending = track.DisposeAsync().AsTask();
        MoqtObject[] objects = await new SubscribedTrack(subscription).ToArrayAsync(Cancel);
        await ending;
        return objects;
    }

    private static async Task<string[]> ReadGroupAsync(Subscription subscription) =>
        await ReadAsync(await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel)).WaitAsync(TimeSpan.FromSeconds(30), Cancel);

    /// <summary>Reads each object as its number, and its bytes if it's short.</summary>
    private static async Task<string[]> ReadAsync(SubgroupReader reader)
    {
        var objects = new List<string>();
        byte[] buffer = new byte[100_000];
        while (await reader.ReadAsync())
        {
            string payload = "";
            while (await reader.ReadPayloadAsync(buffer) is > 0 and int count)
            {
                payload = Convert.ToHexString(buffer.AsSpan(0, Math.Min(count, 4)));
            }

            objects.Add($"{reader.ObjectId}:{payload}");
        }

        return [.. objects];
    }
}
