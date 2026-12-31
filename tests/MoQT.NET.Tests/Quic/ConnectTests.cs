using System.Security.Cryptography.X509Certificates;

namespace MoQT.NET.Tests.Quic;

public sealed class ConnectTests : IAsyncDisposable
{
    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();
    private readonly MoqtListener _listener;

    public ConnectTests()
    {
        File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());
        _listener = new(port: 0, _certificate, new() { AcceptsOffers = true });
    }

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    public async ValueTask DisposeAsync()
    {
        await _listener.DisposeAsync();
        _certificate.Dispose();
        File.Delete(_trustedFile);
    }

    // Section "Native QUIC": "the `authority`, `path-abempty` and `query` portions of the URI are transmitted in Setup Options".
    // Section "WebTransport": "The client sends an extended CONNECT request to this URI", with https as the scheme.
    [Theory]
    [InlineData("moqt")]
    [InlineData("https")]
    public async Task A_client_names_the_parts_of_the_uri_and_speaks_the_newest_draft(string scheme)
    {
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(Uri("/app?room=1#here", scheme), new() { TrustedCertificateFile = _trustedFile }, Cancel);
        await using MoqtSession server = await AcceptAsync();
        await using MoqtSession client = await connecting;

        Assert.Equal($"{scheme}://localhost:{_listener.Port}/app?room=1", server.RequestedAddress?.AbsoluteUri);
        Assert.Equal(MoqtDraft.Draft23, client.Draft);
    }

    // The newest draft can fall back: a client that offers all of them meets a listener that only knows the older two.
    [Fact]
    public async Task A_client_and_an_older_listener_agree_on_the_newest_they_share()
    {
        await using var listener = new MoqtListener(port: 0, _certificate, new() { Drafts = [MoqtDraft.Draft22, MoqtDraft.Draft18] });
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(
            new Uri($"moqt://localhost:{listener.Port}"), new() { TrustedCertificateFile = _trustedFile }, Cancel);
        await using MoqtSession server = await listener.FirstAsync(Cancel);
        await using MoqtSession client = await connecting;

        Assert.Equal((22, 22), (client.Draft.Number, server.Draft.Number));
    }

    [Fact]
    public async Task An_application_can_choose_the_drafts()
    {
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(
            Uri(), new() { Drafts = [MoqtDraft.Draft18], TrustedCertificateFile = _trustedFile }, Cancel);
        await using MoqtSession server = await AcceptAsync();
        await using MoqtSession client = await connecting;

        Assert.Equal((18, 18), (client.Draft.Number, server.Draft.Number));
    }

    // Section "Termination": without an error, the code is NO_ERROR, which is 0x0.
    [Theory]
    [InlineData("moqt")]
    [InlineData("https")]
    public async Task Disposing_of_a_session_ends_it_for_both_sides(string scheme)
    {
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(Uri(scheme: scheme), new() { TrustedCertificateFile = _trustedFile }, Cancel);
        await using MoqtSession server = await AcceptAsync();
        MoqtSession client = await connecting;

        await client.DisposeAsync();
        await client.DisposeAsync();

        Assert.Equal(0ul, (await client.Closed.WaitAsync(TimeSpan.Zero, Cancel)).ErrorCode);
        Assert.Equal(0ul, (await server.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    // Section "PUBLISH_DONE": TRACK_ENDED is 0x2.
    [Theory]
    [InlineData("moqt")]
    [InlineData("https")]
    public async Task Nothing_is_lost_when_a_track_and_then_its_session_are_disposed_of(string scheme)
    {
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(Uri(scheme: scheme), new() { TrustedCertificateFile = _trustedFile }, Cancel);
        await using MoqtSession server = await AcceptAsync();
        Task<PublishDoneStatus?> receiving;
        long received = 0;
        await using (MoqtSession client = await connecting)
        await using (var track = new PublishedTrack(new(["a"], "b")))
        {
            Task publishing = client.PublishAsync(track, Cancel);
            receiving = ReceiveAsync(await (await server.ReadOffersAsync(Cancel).FirstAsync(Cancel)).TakeAsync(new()));
            await publishing;
            for (int i = 0; i < 4; i++)
            {
                await using GroupWriter group = track.StartGroup();
                await group.WriteAsync(new byte[1_000_000], Cancel);
            }
        }

        Assert.Equal(PublishDoneStatus.TrackEnded, await receiving);
        Assert.Equal(4_000_000, received);

        async Task<PublishDoneStatus?> ReceiveAsync(Subscription subscription)
        {
            byte[] buffer = new byte[100_000];
            await foreach (SubgroupReader reader in subscription.ReadSubgroupsAsync(Cancel))
            {
                while (await reader.ReadAsync())
                {
                    while (await reader.ReadPayloadAsync(buffer) is > 0 and int count)
                    {
                        received += count;
                    }
                }
            }

            return (await subscription.Done)?.Status;
        }
    }

    // Section "Scheduling Algorithm": older groups go first. Otherwise, newer ones could take all the room before the one that is being read has arrived.
    [Fact]
    public async Task Groups_arrive_that_are_much_larger_than_the_room_for_them()
    {
        const int Size = 200_000;
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(
            Uri(), new() { MaxUnreadBytes = 128 << 10, StreamWindow = 64 << 10, TrustedCertificateFile = _trustedFile }, Cancel);
        await using MoqtSession server = await AcceptAsync();
        await using MoqtSession client = await connecting;
        await using var published = new PublishedTrack(new(["a"], "b"));
        Task<SubscribedTrack> subscribing = client.SubscribeAsync(published.Name, cancellationToken: Cancel);
        await (await server.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(published);
        await using SubscribedTrack track = await subscribing;
        for (int i = 0; i < 10; i++)
        {
            await using GroupWriter group = published.StartGroup();
            await group.WriteAsync(new byte[Size], Cancel);
        }

        Assert.All(await track.Take(10).Select(item => item.Payload.Length).ToArrayAsync(Cancel), length => Assert.Equal(Size, length));
    }

    // Section "Termination": a session "can be terminated at any point", so also before the application has read everything.
    [Theory]
    [InlineData(5, 20, true)]
    [InlineData(5, 20_000, true)]
    [InlineData(5, 20_000, false)] // The session ends without PUBLISH_DONE.
    [InlineData(400, 20, true)] // Most of these are still unread when the session ends.
    public async Task A_slow_subscriber_gets_everything_after_the_publisher_has_left(int groups, int size, bool endsTrack)
    {
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(Uri(), new() { TrustedCertificateFile = _trustedFile }, Cancel);
        await using MoqtSession server = await AcceptAsync();
        Task<int> reading;
        Subscription subscription;
        await using (MoqtSession client = await connecting)
        {
            var track = new PublishedTrack(new(["a"], "b")) { MaxSubscriberBuffer = endsTrack ? 8 << 20 : 1 };
            Task publishing = client.PublishAsync(track, Cancel);
            subscription = await (await server.ReadOffersAsync(Cancel).FirstAsync(Cancel)).TakeAsync(new());
            await publishing;
            reading = ReadSlowlyAsync(subscription);
            for (int i = 0; i < groups; i++)
            {
                await using GroupWriter group = track.StartGroup();
                await group.WriteAsync(new byte[size], Cancel);
            }

            await (endsTrack ? track.DisposeAsync().AsTask() : track.WaitForRoomAsync(Cancel).AsTask()); // Until everything has arrived.
        }

        Assert.Equal(groups, await reading.WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        Assert.Equal(endsTrack ? PublishDoneStatus.TrackEnded : null, (await subscription.Done)?.Status);

        async Task<int> ReadSlowlyAsync(Subscription subscription)
        {
            const int MaxUnread = 250; // MsQuic leaves room for 256 streams that nobody has read.
            int complete = 0;
            byte[] buffer = new byte[size];
            await foreach (SubgroupReader reader in subscription.ReadSubgroupsAsync(Cancel))
            {
                if (complete == Math.Max(0, groups - MaxUnread))
                {
                    await server.Closed.WaitAsync(Cancel); // The publisher has left by now.
                }

                Assert.True(await reader.ReadAsync());
                for (int read = 0; read < size;)
                {
                    read += await reader.ReadPayloadAsync(buffer);
                }

                Assert.False(await reader.ReadAsync());
                complete++;
            }

            return complete;
        }
    }

    // MsQuic acknowledges the end of a stream, but doesn't tell of it before enough of the stream has been read.
    [Fact]
    public async Task A_large_group_that_nobody_has_read_yet_isnt_lost_when_the_publisher_leaves()
    {
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(Uri(), new() { TrustedCertificateFile = _trustedFile }, Cancel);
        MoqtSession server = await AcceptAsync();
        await using MoqtSession client = await connecting;
        Task<SubscribedTrack> subscribing = client.SubscribeAsync(new(["a"], "b"), cancellationToken: Cancel);
        SubscribeRequest request = await server.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        Publication publication = await request.AcceptAsync(new(), properties: []);
        var published = new PublishedTrack(new(["a"], "b"));
        await published.AddSubscriberAsync((_, _, _) => Task.FromResult(publication), Cancel);
        SubscribedTrack track = await subscribing;
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);
        await sender.WriteAsync(0, new byte[100_000]);
        await sender.EndAsync(); // On its own, because the bytes have arrived by now.
        await sender.Arrived;

        Task leaving = LeaveAsync();
        await Task.WhenAny(leaving, Task.Delay(500, Cancel));

        Assert.Equal([100_000], await track.Select(item => item.Payload.Length).ToListAsync(Cancel));
        await leaving.WaitAsync(TimeSpan.FromSeconds(5), Cancel);

        async Task LeaveAsync()
        {
            await published.DisposeAsync();
            await server.DisposeAsync();
        }
    }

    // Section "PUBLISH_DONE": without that message, nothing says that the track has ended.
    [Fact]
    public async Task A_lost_connection_doesnt_look_like_the_end_of_the_track()
    {
        var published = new PublishedTrack(new(["a"], "b")) { MaxSubscriberBuffer = 1 };
        (MoqtSession client, MoqtSession server, Subscription subscription) = await SubscribeAsync(published);
        var track = new SubscribedTrack(subscription);
        await using MoqtSession subscriber = client;
        for (int i = 0; i < 3; i++)
        {
            await using GroupWriter group = published.StartGroup();
            await group.WriteAsync(new byte[100], Cancel);
        }

        await published.WaitForRoomAsync(Cancel); // Until everything has arrived.
        await server.DisposeAsync();

        int count = 0;
        MoqtException error = await Assert.ThrowsAsync<MoqtException>(
            async () =>
            {
                await foreach (MoqtObject item in track.WithCancellation(Cancel))
                {
                    count++;
                }
            });
        Assert.Equal((3, 0ul), (count, error.ErrorCode));
    }

    // RFC 9000, section 4.6: the number of open streams is limited, so far fewer than these can wait at the subscriber.
    [Fact]
    public async Task Any_number_of_groups_can_wait_for_a_slow_subscriber()
    {
        var published = new PublishedTrack(new(["a"], "b"));
        (MoqtSession client, MoqtSession server, Subscription subscription) = await SubscribeAsync(published);
        await using MoqtSession subscriber = client;
        await using MoqtSession publisher = server;
        for (int i = 0; i < 1000; i++)
        {
            await using GroupWriter group = published.StartGroup();
            await group.WriteAsync(new byte[20], Cancel);
        }

        await Wait.UntilAsync(() => subscription.Unread.Subgroups > 200); // All that there is room for, or nearly.
        Task ending = published.DisposeAsync().AsTask();
        List<ulong> groups = await new SubscribedTrack(subscription).Select(item => item.Group).ToListAsync(Cancel);

        await ending;
        Assert.Equal(1000, groups.Count);
        Assert.Equal(groups.Order(), groups);
    }

    // Drafts 18, 22 and 23, section "Subgroups". The parts have more bytes than a stream can take at once.
    [Fact]
    public async Task Subgroups_arrive_side_by_side()
    {
        var published = new PublishedTrack(new(["a"], "b"));
        (MoqtSession client, MoqtSession server, Subscription subscription) = await SubscribeAsync(published);
        await using MoqtSession subscriber = client;
        await using MoqtSession publisher = server;
        Task<List<MoqtObject>> reading = new SubscribedTrack(subscription).Select(item => item with { Payload = item.Payload.ToArray() }).ToListAsync(Cancel).AsTask();
        for (int i = 0; i < 20; i++)
        {
            await using GroupWriter group = published.StartGroup();
            SubgroupWriter extra = group.StartSubgroup(priority: 200);
            for (byte j = 0; j < 20; j++)
            {
                await (j % 2 == 0 ? group.Main : extra).WriteAsync(Enumerable.Repeat(j, 50_000).ToArray(), Cancel);
            }
        }

        await published.DisposeAsync();
        List<MoqtObject> objects = await reading;

        Assert.Equal(400, objects.Count);
        Assert.All(objects, item => Assert.Equal((item.Id % 2, 50_000, false), (item.Subgroup, item.Payload.Length, item.Payload.Span.ContainsAnyExcept((byte)item.Id))));
        foreach (IGrouping<ulong, MoqtObject> part in objects.GroupBy(item => item.Subgroup))
        {
            Assert.Equal(part.OrderBy(item => (item.Group, item.Id)).Select(item => (item.Group, item.Id)), part.Select(item => (item.Group, item.Id)));
        }
    }

    [Theory]
    [InlineData("moqt")]
    [InlineData("https")]
    public async Task A_certificate_that_nobody_trusts_is_a_moqt_error(string scheme) =>
        Assert.Null((await Assert.ThrowsAnyAsync<MoqtException>(() => MoqtSession.ConnectAsync(Uri(scheme: scheme), cancellationToken: Cancel))).ErrorCode);

    // Section "MOQT URI Scheme". A mistake in the call comes from the task, like any other error.
    [Theory]
    [InlineData("http://localhost")]
    [InlineData("moqt:///app")]
    [InlineData("localhost")]
    [InlineData(null)]
    [InlineData("moqt://localhost", true)]
    public async Task Wrong_arguments_fail_the_task(string? uri, bool hasNoDrafts = false)
    {
        Uri? server = uri is null ? null : new Uri(uri, UriKind.RelativeOrAbsolute);
        Task connecting = MoqtSession.ConnectAsync(server!, hasNoDrafts ? new() { Drafts = [] } : new(), Cancel);

        await Assert.ThrowsAnyAsync<ArgumentException>(() => connecting);
    }

    private Uri Uri(string rest = "", string scheme = "moqt") => new($"{scheme}://localhost:{_listener.Port}{rest}");

    private async Task<(MoqtSession Client, MoqtSession Server, Subscription Subscription)> SubscribeAsync(PublishedTrack published)
    {
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(Uri(), new() { TrustedCertificateFile = _trustedFile }, Cancel);
        MoqtSession server = await AcceptAsync();
        MoqtSession client = await connecting;
        Task<Subscription> subscribing = client.RequestTrackAsync(published.Name, new(), Cancel);
        SubscribeRequest request = await server.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        await request.AcceptAsync(published);
        return (client, server, await subscribing);
    }

    private async Task<MoqtSession> AcceptAsync() => await _listener.FirstAsync(Cancel);
}
