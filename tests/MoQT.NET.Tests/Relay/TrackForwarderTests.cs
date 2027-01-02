using MoQT.NET.Relay;

namespace MoQT.NET.Tests.Relay;

public class TrackForwarderTests
{
    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Datagrams_that_came_early_are_not_left_waiting()
    {
        var track = new PublishedTrack(new(["a"], "b"));
        Subscription from = await TakeAsync(track);
        track.TrySendDatagram(new byte[] { 5 });
        await Wait.UntilAsync(() => from.Unread.Datagrams == 1);
        var to = new PublishedTrack(track.Name, [], largest: null);

        Task forwarding = new TrackForwarder(from, new(to, maxRemembered: 10, from)).RunAsync();

        Location? largest = null;
        await Assert.ThrowsAsync<InvalidOperationException>(() => to.AddSubscriberAsync(
            (seen, _, _) =>
            {
                largest = seen;
                throw new InvalidOperationException(); // Nobody subscribes here.
            },
            Cancel));
        Assert.NotNull(largest);
        await track.DisposeAsync();
        await forwarding;
    }

    [Fact]
    public async Task Older_objects_are_kept_as_they_are()
    {
        var track = new PublishedTrack(new(["a"], "b")) { MaxNewestGroupSize = 1000 };
        SubgroupWriter subgroup = track.StartSubgroup(new(0, GroupId: 5, SubgroupId: 3, Priority: 9, HasProperties: true, EndsGroup: false, StartsSubgroup: true));
        track.Send(subgroup, objectId: 0, [1], [0x3c, 1]);
        Subscription from = await TakeAsync(track);
        PublishedTrack to = Pass(from);

        Task forwarding = new TrackForwarder(from, new(to, maxRemembered: 10, from)).RunAsync();
        await to.WaitForMissedAsync(5);

        KeptObject kept = Assert.Single(to.NewestGroup.Objects);
        Assert.Equal((0ul, 3ul, (byte)9), (kept.Item.Id, kept.SubgroupId!.Value, kept.Priority));
        Assert.Equal([1], kept.Item.Payload.ToArray());
        Assert.Equal([0x3c, 1], kept.Item.Properties.ToArray());
        track.End(subgroup);
        await track.DisposeAsync();
        await forwarding;
    }

    [Fact]
    public async Task Nobody_waits_for_older_objects_of_a_track_that_was_dropped()
    {
        var track = new PublishedTrack(new(["a"], "b")) { MaxNewestGroupSize = 1000 };
        await track.StartGroup().WriteAsync(new byte[] { 1 }, Cancel);
        Subscription from = await TakeAsync(track, room: new TaskCompletionSource().Task);
        Task forwarding = new TrackForwarder(from, new(Pass(from), maxRemembered: 10, from)).RunAsync();

        from.Cancel();

        await forwarding.WaitAsync(TimeSpan.FromSeconds(2), Cancel); // Less than the time that the publisher has for them.
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Another_publisher_doesnt_end_the_wait_for_older_objects(bool hasSome)
    {
        var track = new PublishedTrack(new(["a"], "b")) { MaxNewestGroupSize = 1000 };
        await track.StartGroup().WriteAsync(new byte[] { 1 }, Cancel);
        var same = new PublishedTrack(track.Name) { MaxNewestGroupSize = 1 << 20 };
        await (hasSome ? same.StartGroup().WriteAsync(new byte[100_000], Cancel).AsTask() : Task.CompletedTask);
        Subscription from = await TakeAsync(track, room: new TaskCompletionSource().Task), other = await TakeAsync(same);
        PublishedTrack to = Pass(from);
        var joiner = new SubgroupJoiner(to, maxRemembered: 10, from);
        Task forwarding = new TrackForwarder(from, joiner).RunAsync();
        await same.DisposeAsync();

        await new TrackForwarder(other, joiner).RunAsync();

        Assert.False(to.WaitForMissedAsync(from.Answer.Parameters.LargestObject!.Value.Group).IsCompleted);
        if (hasSome)
        {
            SubgroupReader missed = (await other.Missed!)!;
            await missed.ReadAsync();
            await Assert.ThrowsAnyAsync<Exception>(async () => await missed.ReadAsync()); // The rest of it was refused.
        }

        from.Cancel();
        await forwarding;
    }

    // Section "Multiple Publishers": "The Relay SHOULD attempt to deduplicate Objects before forwarding".
    [Fact]
    public async Task An_object_that_comes_again_isnt_passed_on()
    {
        var track = new PublishedTrack(new(["a"], "b")) { MaxNewestGroupSize = 1000 };
        var to = new PublishedTrack(track.Name) { MaxNewestGroupSize = 1000 };
        Subscription from = await TakeAsync(track), subscriber = await TakeAsync(to);
        Task forwarding = new TrackForwarder(from, new(to, maxRemembered: 10, from)).RunAsync();

        Assert.Equal("from its start: 0 1", await SendAsync(0, 1));
        Assert.Equal("later: 2 3", await SendAsync(0, 1, 2, 3));
        SendAll(1, 2); // Nothing of this is new, so it has no stream.
        Assert.Equal("later: 7", await SendAsync(7));
        Assert.Equal("later: 6 7 8", await SendAsync(6, 7, 8)); // A stream can't leave out objects, so only the first ones can be missing.
        Assert.Equal("later: ", await SendAsync()); // It only says that the group has ended.
        track.TrySend(new ObjectDatagram(0, GroupId: 6, ObjectId: 0, Priority: null, new byte[] { 1 }));
        track.TrySend(new ObjectDatagram(0, GroupId: 6, ObjectId: 0, Priority: null, new byte[] { 2 }));
        track.TrySend(new ObjectDatagram(0, GroupId: 6, ObjectId: 1, Priority: null, new byte[] { 3 }));
        await Wait.UntilAsync(() => subscriber.Unread.Datagrams == 2);

        await track.DisposeAsync();
        await forwarding;

        async Task<string> SendAsync(params ulong[] ids)
        {
            SendAll(ids);
            SubgroupReader reader = await subscriber.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
            var read = new List<ulong>();
            while (await reader.ReadAsync())
            {
                read.Add(reader.ObjectId);
            }

            return $"{(reader.Header.StartsSubgroup ? "from its start" : "later")}: {string.Join(' ', read)}";
        }

        void SendAll(params ulong[] ids)
        {
            SubgroupWriter subgroup = track.StartSubgroup(new(0, GroupId: 5, SubgroupId: 3, Priority: 9, HasProperties: false, EndsGroup: ids is [], StartsSubgroup: ids is [0, ..]));
            Array.ForEach(ids, id => track.Send(subgroup, id, [1], []));
            track.End(subgroup);
        }
    }

    private static PublishedTrack Pass(Subscription from)
    {
        var to = new PublishedTrack(from.Track, [], from.Answer.Parameters.LargestObject) { MaxNewestGroupSize = 1000 };
        to.ExpectMissed();
        return to;
    }

    /// <summary>Takes a track from its start, as a relay does.</summary>
    /// <param name="track">The publisher's track.</param>
    /// <param name="room">Completes when the publisher can open streams.</param>
    internal static async Task<Subscription> TakeAsync(PublishedTrack track, Task? room = null)
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair();
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel);
        MoqtSession publisher = await MoqtSession.StartAsync(server, isServer: true, new(), Cancel), relay = await connecting;
        Task<Subscription> subscribing = relay.SubscribeAsync(track.Name, TrackStart.CurrentGroup, Delivery.Complete, isForRelay: true, Cancel);
        SubscribeRequest request = await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        server.Room = room ?? Task.CompletedTask;
        await request.AcceptAsync(track);
        return await subscribing;
    }
}
