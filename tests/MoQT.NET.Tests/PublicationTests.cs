namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Subscriptions", unless a test names another one. The publisher is the server here.
public class PublicationTests
{
    private const string Setup = "af000000";
    private const string Track = "010161" + "0162"; // a--b

    private static readonly TrackName s_track = new(["a"], "b");

    private readonly InMemoryConnection _client;
    private readonly InMemoryConnection _server;

    public PublicationTests() => (_client, _server) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_subscriber_gets_an_answer_and_an_end()
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        MoqtSession server = await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel);
        MoqtSession client = await connecting;

        for (ulong alias = 1; alias <= 2; alias++)
        {
            Task<Subscription> subscribing = client.SubscribeAsync(s_track, new() { SubscriberPriority = 9 }, Cancel);
            SubscribeRequest request = await server.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
            Assert.Equal((s_track, (byte?)9), (request.Message.Track, request.Message.Parameters.SubscriberPriority));

            Publication publication = await request.AcceptAsync(new() { LargestObject = new(4, 2) }, properties: [0x0e, 0x05]);
            Subscription subscription = await subscribing;
            Assert.Equal((alias, alias), (publication.TrackAlias, subscription.Answer.TrackAlias));
            Assert.Equal(new Location(4, 2), subscription.Answer.Parameters.LargestObject);
            Assert.Equal([0x0e, 0x05], subscription.Answer.Properties);

            await publication.EndAsync(new(StatusCode: 2, StreamCount: 0, "end"));
            Assert.Equal("end", (await subscription.Done.WaitAsync(Cancel))?.Reason);
        }

        await client.CloseAsync();
        Assert.Equal(0, await server.ReadRequestsAsync(Cancel).CountAsync(Cancel));
    }

    [Fact]
    public async Task A_request_can_be_turned_down()
    {
        MoqtSession session = await StartAsync();
        ITransportStream stream = await OpenAsync("030007" + "00" + Track + "00");

        await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).RejectAsync(new(RequestError.DoesNotExist, RetryInterval: 0, "no"));

        Assert.Equal("050005" + "1000" + "026e6f", await ReadAsync(stream, count: 8));
        Assert.Equal("", await ReadAsync(stream, count: 1));
    }

    [Theory]
    [InlineData("03000c" + "00" + Track + "01" + "2503000005", "36")] // Section "Range Filters": INVALID_FILTER.
    [InlineData("03000e" + "00" + "01082e73657373696f6e" + "0162" + "00", "10")] // Section "Session-Level Tracks and Namespaces": DOES_NOT_EXIST.
    [InlineData("060005" + "00" + "010161" + "00", "03")] // PUBLISH_NAMESPACE: NOT_SUPPORTED.
    public async Task Some_requests_never_reach_the_application(string bytes, string code)
    {
        MoqtSession session = await StartAsync();

        ITransportStream stream = await OpenAsync(bytes);

        Assert.StartsWith("05", await ReadAsync(stream, count: 3));
        Assert.Equal(code, await ReadAsync(stream, count: 1));
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Request ID": a client's are even, and none can be there twice. INVALID_REQUEST_ID is 0x4.
    [Theory]
    [InlineData(null, "00", "02", "04")]
    [InlineData(null, "04", "02", "00")]
    [InlineData(0x4ul, "01")]
    [InlineData(0x4ul, "00", "00")]
    [InlineData(0x4ul, "02", "02")]
    public async Task Each_request_needs_a_new_number(ulong? code, params string[] ids)
    {
        MoqtSession session = await StartAsync();

        foreach (string id in ids)
        {
            await OpenAsync("030007" + id + Track + "00");
        }

        int count = await session.ReadRequestsAsync(Cancel).Take(ids.Length).CountAsync(Cancel);
        Assert.Equal(code is null, count == ids.Length);
        Assert.Equal(code, code is null ? null : (ulong)Assert.IsType<MoqtException>(await session.Closed).Error);
    }

    // Section "Session initialization": "Bidirectional streams MUST NOT begin with any other message type".
    [Theory]
    [InlineData("040002" + "0700", true)]
    [InlineData("030007" + "00" + Track + "00", false)]
    public async Task A_stream_of_the_wrong_kind_closes_the_session(string bytes, bool bidirectional)
    {
        MoqtSession session = await StartAsync();

        await OpenAsync(bytes, bidirectional);

        Assert.Equal(SessionError.ProtocolViolation, Assert.IsType<MoqtException>(await session.Closed.WaitAsync(Cancel)).Error);
    }

    private static async Task<string> ReadAsync(ITransportStream stream, int count)
    {
        byte[] bytes = new byte[count];
        return Convert.ToHexStringLower(bytes.AsSpan(0, await stream.ReadAsync(bytes)));
    }

    private async Task<MoqtSession> StartAsync()
    {
        await OpenAsync(Setup, bidirectional: false);
        return await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel);
    }

    private async Task<ITransportStream> OpenAsync(string bytes, bool bidirectional = true)
    {
        ITransportStream stream = await _client.OpenStreamAsync(bidirectional, priority: 0, Cancel);
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream: false);
        return stream;
    }
}
