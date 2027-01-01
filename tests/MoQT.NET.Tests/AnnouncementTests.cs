namespace MoQT.NET.Tests;

// Drafts 18, 22 and 23, sections "Publishing Namespaces" and "PUBLISH_NAMESPACE", unless a test names another one.
public class AnnouncementTests
{
    private InMemoryConnection _client = null!;
    private InMemoryConnection _server = null!;
    private MoqtSession _session = null!;
    private MoqtSession _relay = null!;

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // "A PUBLISH_NAMESPACE is withdrawn by cancelling the request".
    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    [InlineData(23)]
    public async Task A_namespace_is_there_until_it_is_withdrawn(int draft)
    {
        await ConnectAsync(draft);
        Task<Announcement> announcing = _session.AnnounceAsync(["room", "anna"], Cancel);
        AnnounceRequest request = await ReadAnnouncementAsync();
        Assert.Equal(["room", "anna"], request.Namespace.Namespace);
        Assert.False(announcing.IsCompleted);

        await request.AcceptAsync();
        Announcement announcement = await announcing.WaitAsync(Cancel);
        Assert.Equal(["room", "anna"], announcement.Namespace);
        Assert.False(announcement.Ended.IsCompleted || request.Ended.IsCompleted);

        announcement.Dispose();
        await request.Ended.WaitAsync(Cancel);
        await announcement.Ended.WaitAsync(Cancel);
        Assert.False(_session.Closed.IsCompleted);
    }

    [Fact]
    public async Task A_relay_can_refuse()
    {
        await ConnectAsync(23);
        Task<Announcement> announcing = _session.AnnounceAsync(["a"], Cancel);
        AnnounceRequest request = await ReadAnnouncementAsync();

        await request.RejectAsync(RequestError.Unauthorized);

        Assert.Equal(RequestError.Unauthorized, (await Assert.ThrowsAsync<RequestException>(() => announcing)).Error);
        await request.Ended.WaitAsync(Cancel);
        Assert.False(_session.Closed.IsCompleted);
    }

    [Fact]
    public async Task It_ends_with_the_session()
    {
        await ConnectAsync(23);
        Task<Announcement> announcing = _session.AnnounceAsync(["a"], Cancel);
        await (await ReadAnnouncementAsync()).AcceptAsync();
        Announcement announcement = await announcing;

        await _relay.DisposeAsync();

        await announcement.Ended.WaitAsync(Cancel);
    }

    [Fact]
    public async Task Without_a_relay_nobody_waits_for_an_answer()
    {
        await ConnectAsync(23, new() { AcceptsOffers = true });

        Assert.Equal(RequestError.NotSupported, (await Assert.ThrowsAsync<RequestException>(() => _session.AnnounceAsync(["a"], Cancel))).Error);
        await Assert.ThrowsAsync<ArgumentException>(() => _session.AnnounceAsync([".session"], Cancel)); // Section "Session-Level Tracks and Namespaces".
    }

    [Fact]
    public async Task Too_many_that_wait_are_refused()
    {
        await ConnectAsync(23, new() { IsForRelay = true, MaxPendingRequests = 1 });
        Task<Announcement> first = _session.AnnounceAsync(["a"], Cancel);

        Assert.Equal(RequestError.ExcessiveLoad, (await Assert.ThrowsAsync<RequestException>(() => _session.AnnounceAsync(["b"], Cancel))).Error);

        await (await ReadAnnouncementAsync()).AcceptAsync();
        await first;
    }

    [Fact]
    public async Task Too_many_searches_that_wait_are_refused()
    {
        await ConnectAsync(23, new() { IsForRelay = true, MaxPendingRequests = 1 });

        Task<NamespaceChange> refused = await Task.WhenAny(FindAsync("a"), FindAsync("b"));

        Assert.Equal(RequestError.ExcessiveLoad, (await Assert.ThrowsAsync<RequestException>(() => refused)).Error);

        async Task<NamespaceChange> FindAsync(string prefix) => await _session.FindNamespacesAsync([prefix], Cancel).FirstAsync(Cancel);
    }

    [Fact]
    public async Task A_relay_takes_offers_too()
    {
        await ConnectAsync(23);
        Task offering = _session.PublishAsync(new(new(["a"], "b")), Cancel);

        await (await _relay.ReadOffersAsync(Cancel).FirstAsync(Cancel)).AcceptAsync();

        await offering;
    }

    // Drafts 22 and 23, section "Graceful Request Stream Closure": a FIN "is not a request cancellation". Draft 18 doesn't have that.
    [Theory]
    [InlineData(18, true)]
    [InlineData(22, false)]
    [InlineData(23, false)]
    public async Task Ending_the_request_only_withdraws_it_on_draft_18(int draft, bool isOver)
    {
        await ConnectAsync(draft);
        ITransportStream stream = await _client.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);
        await stream.WriteAsync(Convert.FromHexString((draft == 23 ? "0605" : "060005") + "00010161" + "00"), endStream: true); // Request 0, "a", no parameters.
        AnnounceRequest request = await ReadAnnouncementAsync();

        if (!isOver)
        {
            await request.AcceptAsync();
            var answer = new TransportReader(stream, Drafts.Get(draft));
            Assert.Equal(RequestOkMessage.Type, await answer.ReadNumberAsync()); // It's still there to be accepted.
            Assert.False(request.Ended.IsCompleted);
            stream.StopReading(0x1);
        }

        await request.Ended.WaitAsync(Cancel);
    }

    // "A subscriber can cancel the request [...] to revoke acceptance", and "The publisher SHOULD close the session with UNEXPECTED_MESSAGE if it receives more than one" answer.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_publisher_hears_of_the_end_and_checks_the_answer(bool answersTwice)
    {
        (_client, _server) = InMemoryConnection.CreatePair(23);
        await (await _server.OpenStreamAsync(bidirectional: false, priority: 0, Cancel)).WriteAsync(Convert.FromHexString("AF0000"), endStream: false);
        _session = await MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        await _server.AcceptStreamAsync(Cancel); // Its control stream.
        Task<Announcement> announcing = _session.AnnounceAsync(["a"], Cancel);
        ITransportStream request = await _server.AcceptStreamAsync(Cancel);
        await request.WriteAsync(Convert.FromHexString(answersTwice ? "070100070100" : "070100"), endStream: false);
        Announcement announcement = await announcing;

        if (!answersTwice)
        {
            request.Reset(0x1);
        }

        await announcement.Ended.WaitAsync(Cancel);
        if (answersTwice)
        {
            Assert.Equal(0x303ul, (await _session.Closed.WaitAsync(Cancel)).ErrorCode);
        }
    }

    [Fact]
    public async Task A_relay_checks_what_follows_the_request()
    {
        await ConnectAsync(23);
        ITransportStream stream = await _client.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);

        await stream.WriteAsync(Convert.FromHexString("0605" + "00010161" + "00" + "070100"), endStream: false); // An answer, though that's for the relay to give.

        Assert.Equal(0x303ul, (await _relay.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    private async Task<AnnounceRequest> ReadAnnouncementAsync() => await _relay.ReadAnnouncementsAsync(Cancel).FirstAsync(Cancel);

    private async Task ConnectAsync(int draft, MoqtOptions? relay = null)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        _relay = await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel, relay ?? new() { IsForRelay = true });
        _session = await connecting;
    }
}
