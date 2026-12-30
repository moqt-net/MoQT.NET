using System.Threading.Channels;

namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Datagrams", unless a test names another one. The publisher is the server, and its first alias is 1.
public class DatagramTests
{
    private const string Header = "08" + "01" + "05"; // An object of group 5 with the default priority.

    private static readonly TrackName s_track = new(["a"], "b");

    private readonly InMemoryConnection _client;
    private readonly InMemoryConnection _server;
    private MoqtSession _session = null!;
    private Task<Subscription> _subscribing = null!;

    public DatagramTests() => (_client, _server) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Section "Location Filters": "A publisher MUST NOT send objects from outside the requested range."
    // Section "Datagrams": an object that's too large "will be dropped without any explicit notification".
    [Fact]
    public async Task Objects_that_the_subscriber_wants_and_that_fit_are_sent()
    {
        (Publication publication, Subscription subscription) = await AcceptAsync(
            new MessageParameters { Filter = new(LocationFilterType.Range, new(5, 1), new(9, 9)) });

        Assert.False(publication.TrySend(new(0, GroupId: 5, ObjectId: 0, Priority: null, new byte[] { 1 })));
        Assert.True(publication.TrySend(new(0, GroupId: 5, ObjectId: 1, Priority: 3, new byte[] { 2 }, Properties: new byte[] { 0x22, 3 })));
        Assert.False(publication.TrySend(new(0, GroupId: 5, ObjectId: 2, Priority: null, new byte[1200])));
        Assert.True(publication.TrySend(new(0, GroupId: 6, ObjectId: 0, Priority: null, default, ObjectStatus.EndOfTrack)));
        await subscription.UpdateAsync(new() { Forward = false });
        Assert.False(publication.TrySend(new(0, GroupId: 7, ObjectId: 0, Priority: null, new byte[] { 1 })));
        Assert.Equal(new Location(7, 0), (await subscription.UpdateAsync(new() { Forward = true })).LargestObject);
        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        Assert.False(publication.TrySend(new(0, GroupId: 8, ObjectId: 0, Priority: null, new byte[] { 1 })));

        await using IAsyncEnumerator<ObjectDatagram> objects = subscription.ReadDatagrams().ReadAllAsync(Cancel).GetAsyncEnumerator(Cancel);
        Assert.True(await objects.MoveNextAsync());
        Assert.Equal((1ul, 5ul, 1ul, (byte?)3), (objects.Current.TrackAlias, objects.Current.GroupId, objects.Current.ObjectId, objects.Current.Priority));
        Assert.Equal([2], objects.Current.Payload.ToArray());
        Assert.Equal([0x22, 3], objects.Current.Properties.ToArray());
        Assert.True(await objects.MoveNextAsync());
        Assert.Equal((6ul, ObjectStatus.EndOfTrack), (objects.Current.GroupId, objects.Current.Status));
    }

    // Section "Malformed Tracks": a track-only property on a datagram object cancels only that subscription, and the session goes on.
    [Fact]
    public async Task A_track_only_property_on_a_datagram_cancels_the_subscription()
    {
        (Publication publication, Subscription subscription) = await AcceptAsync();

        Assert.True(publication.TrySend(new(0, GroupId: 5, ObjectId: 0, Priority: 3, new byte[] { 2 }, Properties: new byte[] { 0x0e, 0x05 })));

        Assert.Null(await subscription.Done.WaitAsync(Cancel));
        Assert.False(_session.Closed.IsCompleted);
    }

    // Section "Delivery Timeouts and Data Reliability": for datagrams, "if both are non-zero, the smaller of the two is used".
    [Theory]
    [InlineData("", null, null, -1)]
    [InlineData("0214", null, null, 20)]
    [InlineData("0614", null, null, 20)]
    [InlineData("0214" + "0410", null, null, 16)]
    [InlineData("0214", 30ul, 10ul, 10)]
    [InlineData("0214" + "0410", 10ul, 0ul, 10)]
    public void Both_timeouts_count_for_a_datagram(string properties, ulong? wishedObject, ulong? wishedSubgroup, int expected) =>
        Assert.Equal(
            TimeSpan.FromMilliseconds(expected),
            new DeliveryTimeouts(
                Convert.FromHexString(properties),
                new() { ObjectDeliveryTimeout = wishedObject, SubgroupDeliveryTimeout = wishedSubgroup }).ForDatagram());

    // Section "Track Alias": "Objects can be sent before the Subscriber knows the Track Alias".
    [Fact]
    public async Task Objects_can_come_before_the_answer()
    {
        SubscribeRequest request = await RequestAsync();
        await SendAllAsync([Header + "00" + "aa"]);

        (_, Subscription subscription) = await AcceptAsync(request);

        ObjectDatagram datagram = await subscription.ReadDatagrams().ReadAllAsync(Cancel).FirstAsync(Cancel);
        Assert.Equal((5ul, 0ul), (datagram.GroupId, datagram.ObjectId));
        Assert.Equal([0xaa], datagram.Payload.ToArray());
    }

    // Section "Resource Exhaustion"
    [Fact]
    public async Task Only_so_many_can_come_before_the_answer()
    {
        SubscribeRequest request = await RequestAsync();
        await SendAllAsync(Enumerable.Range(0, 1100).Select(id => Header + $"{0x8000 + id:x4}" + "aa"));
        (_, Subscription subscription) = await AcceptAsync(request);

        ObjectDatagram[] objects = await subscription.ReadDatagrams().ReadAllAsync(Cancel).Take(16).ToArrayAsync(Cancel);
        Assert.All(objects, datagram => Assert.InRange(datagram.ObjectId, 0ul, 999ul));
    }

    // Section "Padding Datagrams": "The receiver MUST discard all data received in a padding datagram".
    [Theory]
    [InlineData("f0132b3e29" + "0000")]
    [InlineData("08" + "09" + "05" + "00" + "bb")] // Nobody asked for the alias 9.
    public async Task Datagrams_that_nobody_wants_are_dropped(string bytes)
    {
        (_, Subscription subscription) = await AcceptAsync();

        Send(bytes);
        Send(Header + "00" + "aa");

        Assert.Equal([0xaa], (await subscription.ReadDatagrams().ReadAllAsync(Cancel).FirstAsync(Cancel)).Payload.ToArray());
        Assert.False(_session.Closed.IsCompleted);
    }

    // Section "Resource Exhaustion": an application that only reads streams, or hasn't answered an offer yet, leaves few datagrams waiting.
    [Fact]
    public async Task Too_many_that_wait_push_out_the_oldest()
    {
        (_, Subscription subscription) = await AcceptAsync();
        await SendManyAsync(first: 0);
        await using IAsyncEnumerator<ObjectDatagram> objects = subscription.ReadDatagrams().ReadAllAsync(Cancel).GetAsyncEnumerator(Cancel);
        Assert.True(await objects.MoveNextAsync());
        Assert.Equal(300ul - 16, objects.Current.ObjectId);

        await SendManyAsync(first: 300);

        Assert.True(await objects.MoveNextAsync());
        Assert.Equal(600ul - 256, objects.Current.ObjectId);

        Task SendManyAsync(int first) => SendAllAsync(Enumerable.Range(first, 300).Select(id => Header + $"{0x8000 + id:x4}" + "aa"));
    }

    [Theory]
    [InlineData("10" + "01" + "05" + "00", 0x200)] // An unknown type.
    [InlineData("09" + "01" + "05" + "00" + "02" + "2280" + "aa", 0x201)] // A property that ends too early.
    public async Task A_broken_datagram_closes_the_session(string bytes, ulong code)
    {
        await AcceptAsync();

        Send(bytes);

        Assert.Equal(code, Assert.IsType<SessionException>(await _session.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    // Section "Malformed Tracks": the subscriber "MUST cancel any corresponding subscription". A mandatory track property can't be on an object.
    [Fact]
    public async Task A_malformed_track_is_cancelled()
    {
        (Publication publication, Subscription subscription) = await AcceptAsync();

        Send("09" + "01" + "05" + "00" + "04" + "c0400000" + "aa");

        Assert.Equal(0, await subscription.ReadDatagrams().ReadAllAsync(Cancel).CountAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(4), Cancel));
        await Assert.ThrowsAsync<TaskCanceledException>(() => Task.Delay(TimeSpan.FromSeconds(4), publication.Over));
        Assert.False(_session.Closed.IsCompleted);
    }

    // Section "PUBLISH_DONE": the number of streams says nothing about datagrams, so the subscriber waits a while "in case some objects are still inbound".
    [Fact]
    public async Task Late_objects_still_arrive()
    {
        (Publication publication, Subscription subscription) = await AcceptAsync();
        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        await subscription.Done;
        Assert.Equal(0, await subscription.ReadSubgroupsAsync(Cancel).CountAsync(Cancel));

        Send(Header + "00" + "aa");

        Assert.Equal(1, await subscription.ReadDatagrams().ReadAllAsync(Cancel).CountAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(4), Cancel));
    }

    [Fact]
    public async Task Receiving_objects_in_datagrams_allocates_nothing()
    {
        var pool = new DatagramPool(256);
        var subscription = new Subscription(null!, s_track, new(TrackAlias: 1, new(), []), MoqtDraft.Draft22, () => 0, new(), pool, new());
        await using IAsyncEnumerator<ObjectDatagram> objects = subscription.ReadDatagrams().ReadAllAsync(Cancel).GetAsyncEnumerator(Cancel);
        byte[] sent = Convert.FromHexString(Header + "00" + "aa");
        long before = 0;

        for (int id = 0; id < 2000; id++)
        {
            before = id == 1000 ? GC.GetAllocatedBytesForCurrentThread() : before;
            subscription.TryAdd(ObjectDatagram.Read(pool.Copy(sent))!.Value);
            ValueTask<bool> moving = objects.MoveNextAsync();
            Assert.True(moving.IsCompleted); // Waiting would cost 96 bytes in .NET's channels, because of the token.
            await moving;
            subscription.Return(objects.Current);
        }

        Allocations.AssertNoneSince(before);
    }

    [Theory]
    [InlineData(3)]
    [InlineData(0)]
    public async Task An_application_can_choose_how_many_wait(int count)
    {
        (Publication publication, Subscription subscription) = await AcceptAsync(await RequestAsync(options: new() { MaxWaitingDatagrams = count }));
        ChannelReader<ObjectDatagram> datagrams = subscription.ReadDatagrams();
        for (ulong id = 0; id < 10; id++)
        {
            Assert.True(publication.TrySend(new(0, GroupId: 1, id, Priority: null, new byte[1])));
        }

        await SendAllAsync([]);

        Assert.Equal(count, datagrams.Count);
        Assert.True(count == 0 || (datagrams.TryRead(out ObjectDatagram oldest) && oldest.ObjectId == 7));
    }

    private void Send(string bytes) => Assert.True(_server.TrySendDatagram(Convert.FromHexString(bytes), Timeout.InfiniteTimeSpan));

    /// <summary>Also waits for the session. It takes one datagram after another, so it's done with these once it takes the last one, which is padding.</summary>
    private async Task SendAllAsync(IEnumerable<string> datagrams)
    {
        foreach (string bytes in datagrams.Append("f0132b3e29"))
        {
            Send(bytes);
        }

        await Wait.UntilAsync(() => _client.Datagrams.Count == 0);
    }

    private async Task<SubscribeRequest> RequestAsync(MessageParameters? parameters = null, MoqtOptions? options = null)
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel, options ?? new() { ReorderingTimeout = TimeSpan.FromSeconds(1) });
        MoqtSession server = await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel);
        _session = await connecting;
        _subscribing = _session.RequestTrackAsync(s_track, parameters ?? new(), Cancel);
        return await server.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
    }

    private async Task<(Publication Publication, Subscription Subscription)> AcceptAsync(MessageParameters? parameters = null) =>
        await AcceptAsync(await RequestAsync(parameters));

    private async Task<(Publication Publication, Subscription Subscription)> AcceptAsync(SubscribeRequest request) =>
        (await request.AcceptAsync(new(), properties: []), await _subscribing);
}
