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

        Task forwarding = new TrackForwarder(from, to).RunAsync();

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

        Task forwarding = new TrackForwarder(from, to).RunAsync();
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
        Task forwarding = new TrackForwarder(from, Pass(from)).RunAsync();

        from.Cancel();

        await forwarding.WaitAsync(TimeSpan.FromSeconds(2), Cancel); // Less than the time that the publisher has for them.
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
    private static async Task<Subscription> TakeAsync(PublishedTrack track, Task? room = null)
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
