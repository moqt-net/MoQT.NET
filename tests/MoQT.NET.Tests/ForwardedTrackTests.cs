using Microsoft.Extensions.Time.Testing;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

// Drafts 18, 22 and 23, section "Relay Object Handling": a relay "MUST NOT modify Object fields when forwarding". The relay is the client, and offers its track.
public class ForwardedTrackTests
{
    private static readonly TrackName s_name = new(["live", "room-1"], "video");
    private static readonly byte[] s_properties = [0x3C, 0x05]; // A number that this library doesn't know.

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    [InlineData(23)]
    public async Task Objects_keep_everything_that_their_publisher_gave_them(int draft)
    {
        var track = new PublishedTrack(s_name, [], largest: null);
        Subscription subscription = await SubscribeAsync(track, draft);

        SubgroupWriter first = track.StartSubgroup(Header(group: 1000, subgroup: 3) with { Priority = 9, HasProperties = true });
        track.Send(first, objectId: 3, [1], s_properties);
        track.Send(first, objectId: 7, [], []); // It left out some numbers, which can be in other subgroups.
        track.Send(first, objectId: 8, [], [], ObjectStatus.EndOfGroup);
        track.End(first);
        SubgroupWriter second = track.StartSubgroup(Header(group: 2) with { EndsGroup = true, StartsSubgroup = false }); // An older group can come later.
        track.Send(second, objectId: 5, [2], []);
        track.End(second);

        SubgroupReader[] parts = await subscription.ReadSubgroupsAsync(Cancel).Take(2).OrderBy(part => part.Group).ToArrayAsync(Cancel);
        Assert.Equal(Header(group: 2) with { TrackAlias = parts[0].Header.TrackAlias, Priority = 128, EndsGroup = true, StartsSubgroup = false }, parts[0].Header);
        Assert.Equal(Header(group: 1000, subgroup: 3) with { TrackAlias = parts[1].Header.TrackAlias, Priority = 9, HasProperties = true }, parts[1].Header);
        Assert.Equal(["5:02::Normal"], await ReadAsync(parts[0]));
        Assert.Equal(["3:01:3C05:Normal", "7:::Normal", "8:::EndOfGroup"], await ReadAsync(parts[1]));
    }

    // Section "Relay Track Handling": it "MUST include all Properties associated with a Track". Section "Subscriber Interactions": LARGEST_OBJECT comes from the publisher at first.
    [Fact]
    public async Task The_track_keeps_its_properties_and_its_largest_object()
    {
        byte[] properties = [0x0E, 0x07, .. (byte[])[0x3C - 0x0E, 0x05]]; // DEFAULT_PUBLISHER_PRIORITY and an unknown one.
        var track = new PublishedTrack(s_name, properties, largest: new(1000, 5));

        SubscribeOkMessage before = (await SubscribeAsync(track)).Answer;
        track.TrySend(new ObjectDatagram(TrackAlias: 0, GroupId: 999, ObjectId: 0, Priority: null, new byte[] { 1 }));
        Location? late = (await SubscribeAsync(track)).Answer.Parameters.LargestObject;
        track.Send(track.StartSubgroup(Header(group: 1001)), objectId: 2, [1], []);
        Subscription after = await SubscribeAsync(track);
        track.Send(track.StartSubgroup(Header(group: 1002)), objectId: 0, [1], []);

        Assert.Equal(properties, before.Properties);
        Assert.Equal(new Location(1000, 5), before.Parameters.LargestObject);
        Assert.Equal(new Location(1000, 5), late);
        Assert.Equal(new Location(1001, 2), after.Answer.Parameters.LargestObject);
        Assert.Equal((byte)7, (await after.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel)).Header.Priority); // Its header left that to the track.
    }

    // Section "Closing Subgroup Streams": if not all objects of a subgroup were sent, the stream has to be reset. FIRST_OBJECT means the original publisher's first one.
    [Fact]
    public async Task A_subgroup_that_the_publisher_cut_off_isnt_complete_for_subscribers_either()
    {
        var track = new PublishedTrack(s_name, [], largest: null);
        Subscription early = await SubscribeAsync(track);
        SubgroupWriter subgroup = track.StartSubgroup(Header(group: 1));
        track.Send(subgroup, objectId: 0, [1], []);
        Subscription late = await SubscribeAsync(track);
        track.Send(subgroup, objectId: 1, [2], []);

        SubgroupReader[] parts = [await early.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel), await late.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel)];
        Assert.Equal([true, false], parts.Select(part => part.Header.StartsSubgroup));
        Assert.True(await parts[0].ReadAsync());
        Assert.True(await parts[0].ReadAsync());
        Assert.True(await parts[1].ReadAsync());
        Assert.Equal(1ul, parts[1].ObjectId);
        track.End(subgroup, isComplete: false);

        foreach (SubgroupReader part in parts)
        {
            QuicException reset = await Assert.ThrowsAsync<QuicException>(async () => await part.ReadAsync());
            Assert.Equal((ulong)StreamError.Cancelled, reset.ErrorCode);
        }
    }

    [Fact]
    public async Task Datagrams_keep_everything_too()
    {
        var track = new PublishedTrack(s_name, [], largest: null);
        Subscription subscription = await SubscribeAsync(track);

        Assert.True(track.TrySend(new(TrackAlias: 77, GroupId: 5, ObjectId: 6, Priority: 7, new byte[] { 8 }, Properties: s_properties, EndsGroup: true)));

        ObjectDatagram datagram = await subscription.ReadDatagrams().ReadAsync(Cancel);
        Assert.Equal((5ul, 6ul, (byte?)7, true), (datagram.GroupId, datagram.ObjectId, datagram.Priority, datagram.EndsGroup));
        Assert.Equal([8], datagram.Payload.ToArray());
        Assert.Equal(s_properties, datagram.Properties.ToArray());

        await track.DisposeAsync();
        Assert.False(track.TrySend(datagram)); // It can arrive after the message that ends its track.
    }

    // An own track goes as fast as its slowest subscriber. Here, that would let one hold up everybody else.
    [Fact]
    public async Task A_subscriber_that_is_too_far_behind_the_others_loses_a_complete_track()
    {
        var track = new PublishedTrack(s_name, [], largest: null) { MaxSubscriberBuffer = 300_000 };
        Subscription slow = await SubscribeAsync(track), good = await SubscribeAsync(track);
        SubgroupWriter subgroup = track.StartSubgroup(Header(group: 1));
        byte[] payload = new byte[100_000];
        SubgroupReader? reader = null;

        for (ulong id = 0; id < 10; id++)
        {
            await track.WaitForRoomAsync(subgroup, Cancel);
            track.Send(subgroup, id, payload, []);
            reader ??= await good.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
            Assert.True(await reader.ReadAsync());
            while (await reader.ReadPayloadAsync(payload) > 0)
            {
            }
        }

        Assert.Equal(PublishDoneStatus.TooFarBehind, (await slow.Done.WaitAsync(Cancel))?.Status);
        Assert.False(good.Done.IsCompleted);
        Assert.True(track.HasSubscribers);
    }

    [Fact]
    public async Task The_publisher_waits_while_every_subscriber_of_a_complete_track_is_behind()
    {
        var track = new PublishedTrack(s_name, [], largest: null) { MaxSubscriberBuffer = 300_000 };
        Subscription[] subscriptions = [await SubscribeAsync(track), await SubscribeAsync(track)];
        SubgroupWriter subgroup = track.StartSubgroup(Header(group: 1));
        for (ulong id = 0; id < 10; id++)
        {
            track.Send(subgroup, id, new byte[100_000], []); // Several streams can pass the wait at once, so this can go over the limit.
        }

        track.End(subgroup);
        Task waiting = track.WaitForRoomAsync(subgroup, Cancel).AsTask();
        Assert.False(waiting.IsCompleted);
        Assert.Equal(10, (await ReadAsync(await subscriptions[0].ReadSubgroupsAsync(Cancel).FirstAsync(Cancel))).Length);
        await waiting; // One of them is enough.
        Assert.Equal(10, (await ReadAsync(await subscriptions[1].ReadSubgroupsAsync(Cancel).FirstAsync(Cancel))).Length);
    }

    // A relay reads several groups at once. A subscriber that wants the first one first takes nothing else until it has that, so later ones mustn't shut it out.
    [Fact]
    public async Task Later_groups_of_a_complete_track_cant_take_all_the_room()
    {
        var track = new PublishedTrack(s_name, [], largest: null) { MaxSubscriberBuffer = 300_000 };
        Subscription subscription = await SubscribeAsync(track);
        SubgroupWriter first = track.StartSubgroup(Header(group: 1)), later = track.StartSubgroup(Header(group: 2));
        track.Send(first, objectId: 0, [1], []);
        SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        await ReadObjectAsync(reader);
        for (ulong id = 0; id < 5; id++)
        {
            track.Send(later, id, new byte[100_000], []);
        }

        Assert.False(track.WaitForRoomAsync(later, Cancel).AsTask().IsCompleted);
        for (ulong id = 1; id < 10; id++)
        {
            await track.WaitForRoomAsync(first, Cancel);
            track.Send(first, id, new byte[100_000], []);
            Assert.False(track.WaitForRoomAsync(first, Cancel).AsTask().IsCompleted); // One at a time is enough.
            await ReadObjectAsync(reader);
        }

        Assert.False(subscription.Done.IsCompleted);
    }

    [Fact]
    public async Task A_subscriber_that_is_close_behind_another_one_keeps_a_complete_track()
    {
        var track = new PublishedTrack(s_name, [], largest: null) { MaxSubscriberBuffer = 300_000 };
        Subscription ahead = await SubscribeAsync(track), behind = await SubscribeAsync(track);
        SubgroupWriter subgroup = track.StartSubgroup(Header(group: 1));
        for (ulong id = 0; id < 4; id++)
        {
            track.Send(subgroup, id, new byte[100_000], []);
        }

        SubgroupReader reader = await ahead.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        await ReadObjectAsync(reader);
        await ReadObjectAsync(reader); // It has two waiting now, and the other one four, which is all its room and one more.
        track.Send(subgroup, objectId: 4, new byte[100_000], []);
        track.End(subgroup);

        Assert.Equal(5, (await ReadAsync(await behind.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel))).Length);
        Assert.False(behind.Done.IsCompleted);
    }

    // Section "Delivery Timeouts": here, a relay skips the least important subgroup first. Each one of a group comes on its own, so what goes together is known by its number.
    [Fact]
    public async Task Less_important_subgroups_of_a_live_track_are_given_up_first()
    {
        var track = new PublishedTrack(s_name, Delivery.Live(TimeSpan.FromMinutes(1)).ToProperties(priority: 100), largest: null) { MaxSubscriberBuffer = 150_000 };
        var answer = new TaskCompletionSource();
        Task<Subscription> subscribing = SubscribeAsync(track, answer: answer.Task);
        await Wait.UntilAsync(() => track.HasSubscribers);

        SubgroupWriter important = track.StartSubgroup(Header(group: 1)), extra = track.StartSubgroup(Header(group: 1, subgroup: 1) with { Priority = 200 });
        track.Send(important, objectId: 0, new byte[100_000], []);
        track.Send(extra, objectId: 1, new byte[100_000], []);
        track.Send(important, objectId: 2, new byte[100_000], []);
        track.Send(important, objectId: 3, new byte[10], []); // Here, more waits than the limit allows.
        track.End(important);
        track.End(extra);
        SubgroupWriter last = track.StartSubgroup(Header(group: 1, subgroup: 2) with { Priority = 201 });
        track.Send(last, objectId: 4, [1], []);
        track.End(last);
        answer.SetResult();
        Subscription subscription = await subscribing;
        _ = track.EndAsync(PublishDoneStatus.TrackEnded, "");

        var arrived = new List<(ulong Subgroup, int Objects)>();
        await foreach (SubgroupReader part in subscription.ReadSubgroupsAsync(Cancel))
        {
            arrived.Add((part.Subgroup, (await ReadAsync(part)).Length));
        }

        Assert.Equal([(0ul, 3)], arrived);
    }

    // A reader takes the streams with the same subgroup number one after another, so the order in which they come counts.
    [Theory]
    [InlineData("object", false, "2.1 1.0 2.0")]
    [InlineData("object", true, "2.1 1.0 2.0")]
    [InlineData("end", false, "2.1 2.0")]
    [InlineData("time", false, "2.1 2.0")]
    public async Task A_group_waits_a_moment_for_the_rest_of_an_earlier_one(string release, bool isSideBySide, string expected)
    {
        var time = new FakeTimeProvider();
        var track = new PublishedTrack(s_name, isSideBySide ? [0x22, 0x02] : [], largest: null) { Time = time, ReorderingTimeout = TimeSpan.FromSeconds(1) };
        SubgroupWriter current = track.StartSubgroup(Header(group: 1)), next = track.StartSubgroup(Header(group: 2)), other = track.StartSubgroup(Header(group: 2, subgroup: 1));
        track.Send(current, objectId: 0, [1], []);
        await using IAsyncEnumerator<SubgroupReader> parts = (await SubscribeAsync(track)).ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);

        track.Send(next, objectId: 0, [2], []);
        track.Send(other, objectId: 1, [3], []); // Those with different numbers don't wait for each other.

        foreach (string part in expected.Split(' '))
        {
            Assert.True(await parts.MoveNextAsync());
            Assert.Equal(part, $"{parts.Current.Group}.{parts.Current.Subgroup}");
            if (part == "2.1")
            {
                switch (release)
                {
                    case "object": track.Send(current, objectId: 1, [4], []); break;
                    case "end": track.End(current); break;
                    default: time.Advance(TimeSpan.FromSeconds(1)); break;
                }
            }
        }
    }

    [Fact]
    public async Task A_group_that_stays_open_holds_up_later_ones_only_once()
    {
        var time = new FakeTimeProvider();
        var track = new PublishedTrack(s_name, [], largest: null) { Time = time, ReorderingTimeout = TimeSpan.FromSeconds(1) };
        track.Send(track.StartSubgroup(Header(group: 1)), objectId: 0, [1], []);
        IAsyncEnumerable<ulong> groups = (await SubscribeAsync(track)).ReadSubgroupsAsync(Cancel).Select(part => part.Group);

        Array.ForEach<ulong>([2, 3, 4], group => SendGroup(track, group));
        time.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal([2, 3, 4], await groups.Take(3).ToArrayAsync(Cancel));

        SendGroup(track, 5);
        Assert.Equal(5ul, await groups.FirstAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(5), Cancel));
    }

    [Fact]
    public async Task Groups_that_waited_keep_their_order()
    {
        var track = new PublishedTrack(s_name, [0x22, 0x02], largest: null) { ReorderingTimeout = TimeSpan.FromMinutes(1) };
        SubgroupWriter first = track.StartSubgroup(Header(group: 0));
        var answer = new TaskCompletionSource();
        Task<Subscription> subscribing = SubscribeAsync(track, answer: answer.Task);
        await Wait.UntilAsync(() => track.HasSubscribers);

        ulong[] groups = [.. Enumerable.Range(1, 50).Select(group => (ulong)group)];
        Array.ForEach(groups, group => SendGroup(track, group));
        track.End(first);
        answer.SetResult();

        Assert.Equal(groups, await (await subscribing).ReadSubgroupsAsync(Cancel).Select(part => part.Group).Take(groups.Length).ToArrayAsync(Cancel));
    }

    private static void SendGroup(PublishedTrack track, ulong group)
    {
        SubgroupWriter subgroup = track.StartSubgroup(Header(group));
        track.Send(subgroup, objectId: 0, [1], []);
        track.End(subgroup);
    }

    private static async Task ReadObjectAsync(SubgroupReader reader)
    {
        Assert.True(await reader.ReadAsync());
        while (await reader.ReadPayloadAsync(new byte[100_000]) > 0)
        {
        }
    }

    private static SubgroupHeader Header(ulong group, ulong subgroup = 0) =>
        new(TrackAlias: 0, group, subgroup, Priority: null, HasProperties: false, EndsGroup: false, StartsSubgroup: true);

    private static async Task<string[]> ReadAsync(SubgroupReader reader)
    {
        var objects = new List<string>();
        byte[] buffer = new byte[100_000];
        while (await reader.ReadAnyAsync())
        {
            int length = await reader.ReadPayloadAsync(buffer);
            objects.Add($"{reader.ObjectId}:{Convert.ToHexString(buffer.AsSpan(0, Math.Min(length, 4)))}:{Convert.ToHexString(reader.Properties.Span)}:{reader.Status}");
        }

        return [.. objects];
    }

    private static async Task<Subscription> SubscribeAsync(PublishedTrack track, int draft = 22, Task? answer = null)
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair(draft);
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel);
        MoqtSession subscriber = await MoqtSession.StartAsync(server, isServer: true, new(), Cancel);
        Task publishing = (await connecting).PublishAsync(track, Cancel);
        PublishRequest offer = await subscriber.ReadOffersAsync(Cancel).FirstAsync(Cancel);
        await (answer ?? Task.CompletedTask);
        Subscription subscription = await offer.TakeAsync(new());
        await publishing;
        return subscription;
    }
}
