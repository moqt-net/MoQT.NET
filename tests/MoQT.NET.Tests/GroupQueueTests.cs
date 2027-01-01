using Microsoft.Extensions.Time.Testing;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

public class GroupQueueTests
{
    private readonly InMemoryConnection _subscriber;
    private readonly InMemoryConnection _publisher;
    private readonly FakeTimeProvider _time = new();

    public GroupQueueTests() => (_subscriber, _publisher) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task What_waits_is_sent_in_order_or_dropped_without_a_subscriber(bool hasSubscriber)
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync();
        var queue = new GroupQueue(_time);
        QueuedObject[] objects = [Create(id: 2, length: 1), Create(id: 3, length: 0), Create(id: 4, length: 10_000)]; // Too much to be read ahead.
        var opened = new List<QueuedObject>();
        var sent = new List<QueuedObject>();
        queue.Add(objects[0]);
        Task sending = queue.SendAsync(Open, sent.Add);
        queue.Add(objects[1]);
        queue.Add(objects[2]);
        await Wait.UntilAsync(() => sent.Count == 3);
        Assert.False(sending.IsCompleted);

        queue.End();
        queue.End();

        if (hasSubscriber)
        {
            SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
            Assert.False(sending.IsCompleted); // Not before everything has arrived.
            foreach (QueuedObject item in objects)
            {
                Assert.True(await reader.ReadAsync());
                Assert.Equal((item.Id, (ulong)item.Payload.Length), (reader.ObjectId, reader.PayloadLength));
            }

            Assert.False(await reader.ReadAsync());
        }

        await sending.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        Assert.Equal(objects, sent);
        Assert.Equal([objects[0]], opened);

        SubgroupSender? Open(QueuedObject? first)
        {
            opened.Add(first!);
            return hasSubscriber ? publication.OpenSubgroup(groupId: 0) : null;
        }
    }

    // Otherwise, the subscription could end while they are on their way, which resets them.
    [Fact]
    public async Task A_group_isnt_over_until_its_objects_have_arrived()
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync();
        var queue = new GroupQueue(_time);
        queue.Add(Create(id: 0, length: 1));
        queue.End();

        Task sending = queue.SendAsync(_ => publication.OpenSubgroup(groupId: 0), onSent: _ => { }); // Nothing here has to wait until all is written.

        Assert.False(sending.IsCompleted);
        await ReadAllAsync(await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel));
        await sending.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
    }

    // Drafts 18 and 22, section "Delivery Timeouts and Data Reliability": the time starts when the application writes an object or ends the group.
    // DELIVERY_TIMEOUT is 0x2.
    [Theory]
    [InlineData(500, 0, false)] // The object has waited for too long.
    [InlineData(0, 500, false)] // The time starts before there is a subscriber, when the group ends.
    [InlineData(0, 500, true)] // The group ends while its object is on its way.
    public async Task The_time_in_the_queue_counts(int objectTimeout, int subgroupTimeout, bool isOpen)
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync(
            new() { ObjectDeliveryTimeout = (ulong)objectTimeout, SubgroupDeliveryTimeout = (ulong)subgroupTimeout });
        InMemoryStream? controlStream = _publisher.LastOpened;
        var queue = new GroupQueue(_time);
        queue.Add(Create(id: 0, length: 1_000_000));
        Task sending = isOpen ? SendAsync() : Task.CompletedTask;
        queue.End();
        SubgroupReader? reader = isOpen ? await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel) : null;
        _time.Advance(TimeSpan.FromMilliseconds(700));
        sending = isOpen ? sending : SendAsync();

        await sending.WaitAsync(TimeSpan.FromSeconds(30), Cancel);

        if (reader is not null)
        {
            Assert.Equal(0x2ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAllAsync(reader))).ErrorCode);
        }
        else
        {
            Assert.Same(controlStream, _publisher.LastOpened); // There's no stream for the group.
        }

        Task SendAsync() => queue.SendAsync(_ => publication.OpenSubgroup(groupId: 0), _ => { });
    }

    // The transport can put each write into a packet of its own, however short that is.
    [Theory]
    [InlineData(50, 160, 1)]
    [InlineData(1000, 160, 10)] // At most 16 KiB and one more object in each.
    [InlineData(3, 20_000, 3)] // Longer ones aren't copied, so each has a write of its own.
    public async Task Small_objects_that_wait_together_are_written_together(int objects, int length, int writes)
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync();
        var queue = new GroupQueue(_time);
        for (int i = 0; i < objects; i++)
        {
            queue.Add(Create((ulong)i, length));
        }

        int sent = 0;
        Task sending = queue.SendAsync(_ => publication.OpenSubgroup(groupId: 0), _ => sent++);
        SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        for (int i = 0; i < objects; i++)
        {
            Assert.True(await reader.ReadAsync());
            Assert.Equal(((ulong)i, (ulong)length), (reader.ObjectId, reader.PayloadLength));
        }

        await Wait.UntilAsync(() => sent == objects);
        Assert.Equal(writes, _publisher.LastOpened!.Writes);
        queue.End();
        Assert.False(await reader.ReadAsync());
        await sending.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    // Section "Location Filters": object 2 is out of the range, so nothing follows that could take the ones before it along.
    [Fact]
    public async Task Objects_that_wait_together_with_unwanted_ones_are_sent()
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync(
            new() { Filter = new(LocationFilterType.Range, new(0, 0), new(0, 1)) });
        var queue = new GroupQueue(_time);
        for (ulong i = 0; i < 3; i++)
        {
            queue.Add(Create(i, length: 1));
        }

        _ = queue.SendAsync(_ => publication.OpenSubgroup(groupId: 0), _ => { });

        SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        Assert.True(await reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        Assert.True(await reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        Assert.Equal(1ul, reader.ObjectId);
    }

    // The same section: DELIVERY_TIMEOUT is 0x2.
    [Fact]
    public async Task The_oldest_of_the_objects_that_are_written_together_says_how_long_they_can_wait()
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync(new() { ObjectDeliveryTimeout = 1000 });
        QueuedObject oldest = Create(id: 1, length: 1000);
        _time.Advance(TimeSpan.FromMilliseconds(700));
        var queue = new GroupQueue(_time);
        queue.Add(Create(id: 0, length: 65_000)); // Nearly all that the stream takes before anyone reads it.
        queue.Add(oldest);
        queue.Add(Create(id: 2, length: 1000));
        _ = queue.SendAsync(_ => publication.OpenSubgroup(groupId: 0), _ => { });
        SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        await Wait.UntilAsync(() => _publisher.LastOpened!.Written > 67_000);

        _time.Advance(TimeSpan.FromMilliseconds(300));

        Assert.Equal(0x2ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAllAsync(reader).WaitAsync(TimeSpan.FromSeconds(30), Cancel))).ErrorCode);
    }

    private QueuedObject Create(ulong id, int length)
    {
        var item = new QueuedObject();
        item.Fill(id, new byte[length], _time.GetTimestamp(), uses: 1);
        return item;
    }

    private static async Task ReadAllAsync(SubgroupReader reader)
    {
        while (await reader.ReadAsync())
        {
            // The next call passes over the payload.
        }
    }

    private async Task<(Publication Publication, Subscription Subscription)> SubscribeAsync(MessageParameters? wishes = null)
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_subscriber, isServer: false, new(), Cancel);
        MoqtSession publisher = await MoqtSession.StartAsync(_publisher, isServer: true, new(), Cancel, new() { Time = _time });
        Task<Subscription> subscribing = (await connecting).RequestTrackAsync(new(["a"], "b"), wishes ?? new(), Cancel);
        Publication publication = await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(), properties: []);
        return (publication, await subscribing);
    }
}
