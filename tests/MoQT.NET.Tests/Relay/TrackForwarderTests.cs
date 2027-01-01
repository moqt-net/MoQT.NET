using MoQT.NET.Relay;

namespace MoQT.NET.Tests.Relay;

public class TrackForwarderTests
{
    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Datagrams_that_came_early_are_not_left_waiting()
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair();
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel);
        MoqtSession publisher = await MoqtSession.StartAsync(server, isServer: true, new(), Cancel), relay = await connecting;
        var track = new PublishedTrack(new(["a"], "b"));
        Task<SubscribedTrack> subscribing = relay.SubscribeAsync(track.Name, cancellationToken: Cancel);
        await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(track);
        Subscription from = (await subscribing).Subscription;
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
}
