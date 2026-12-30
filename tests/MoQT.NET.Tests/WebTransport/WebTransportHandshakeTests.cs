using MoQT.NET.Quic;
using MoQT.NET.WebTransport;

namespace MoQT.NET.Tests.WebTransport;

// WebTransport over HTTP/3, drafts 02 and 07, section "Creating a New Session", unless a test names something else. The client is written out here.
public class WebTransportHandshakeTests
{
    private const string Settings = "00" + "0402" + "3301";
    private const string Page = "https://example.com";

    private static readonly (string Name, string Value)[] s_request =
    [
        (":method", "CONNECT"), (":scheme", "https"), (":authority", "localhost:4443"), (":path", "/moq?token=1"), (":protocol", "webtransport"),
        ("origin", Page), ("wt-available-protocols", "\"moqt-18\", \"moqt-22\""),
    ];

    private readonly InMemoryConnection _client;
    private readonly InMemoryConnection _server;
    private readonly CancellationTokenSource _limit = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
    private readonly List<string> _origins = [];

    public WebTransportHandshakeTests() => (_client, _server) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // The names are what Chrome 159, Firefox 162 and Safari 27.2 look for.
    [Fact]
    public async Task A_page_gets_a_session_with_the_newest_draft_that_both_know()
    {
        Task<WebTransportConnection> accepting = AcceptAsync();
        await OpenAsync(Settings);

        (ITransportStream stream, string answer) = await AskAsync(s_request);

        Assert.Equal(":status=200 sec-webtransport-http3-draft=draft02 wt-protocol=\"moqt-22\"", answer);
        WebTransportConnection session = await accepting;
        Assert.Equal(MoqtDraft.Draft22, session.Draft);
        Assert.Equal([Page], _origins);
        await stream.WriteAsync(default, endStream: true); // Which ends the session.
        Assert.False((await session.Closed).IsLocal);
    }

    // Browsers send more in a query than RFC 3986 allows, like { or a % on its own. A token in it has to stay as it is.
    [Theory]
    [InlineData("localhost:4443", "/moq/../a?token=%2f%41+{x}|100%", Page)]
    [InlineData("[::1]", "/", null)]
    public async Task A_session_knows_what_its_client_asked_for(string authority, string path, string? origin)
    {
        Task<WebTransportConnection> accepting = AcceptAsync();
        await OpenAsync(Settings);
        await AskAsync([.. s_request[..2], (":authority", authority), (":path", path), s_request[4], s_request[6], .. origin is null ? [] : new[] { ("origin", origin) }]);

        Task<MoqtSession> starting = MoqtSession.StartAsync(await accepting, isServer: true, new(), Cancel);
        await OpenAsync("4054" + "00" + "af000000");
        MoqtSession session = await starting;

        Assert.Equal(("https", authority, path), (session.RequestedAddress!.Scheme, session.RequestedAddress.Authority, session.RequestedAddress.PathAndQuery));
        Assert.Equal(origin, session.Origin);
    }

    // MoQT, sections "AUTHORITY" and "PATH": INVALID_AUTHORITY (0x19) and INVALID_PATH (0x8) if one comes "while WebTransport is used".
    [Theory]
    [InlineData("af000003" + "050161", 0x19)]
    [InlineData("af000003" + "01012f", 0x8)]
    public async Task The_setup_message_cant_ask_for_another_address(string setup, ulong code)
    {
        Task<WebTransportConnection> accepting = AcceptAsync();
        await OpenAsync(Settings);
        (ITransportStream request, _) = await AskAsync(s_request);

        Task<MoqtSession> starting = MoqtSession.StartAsync(await accepting, isServer: true, new(), Cancel);
        await OpenAsync("4054" + "00" + setup);

        byte[] buffer = new byte[100];
        int length = await request.ReadAsync(buffer);
        Assert.EndsWith("6843" + "04" + $"{code:x8}", Convert.ToHexStringLower(buffer[..length]), StringComparison.Ordinal);
        await request.WriteAsync(default, endStream: true); // Which is the answer to that.
        Assert.Equal(code, (ulong)(await Assert.ThrowsAsync<SessionException>(() => starting)).Error);
    }

    // "Servers MUST NOT process any incoming WebTransport requests until the client settings have been received."
    [Fact]
    public async Task A_request_waits_for_the_settings()
    {
        Task<WebTransportConnection> accepting = AcceptAsync();
        Task<(ITransportStream, string Answer)> asking = AskAsync(s_request);
        Assert.False(asking.IsCompleted);

        await OpenAsync(Settings);

        Assert.StartsWith(":status=200", (await asking).Answer, StringComparison.Ordinal);
        await accepting;
    }

    // No page can leave out its origin, so whoever does isn't a browser.
    [Theory]
    [InlineData("\"moqt-18\"", 18)]
    [InlineData("\"moqt-99\",\"moqt-18\";a=1", 18)]
    [InlineData("\"moqt-18\"|\"moqt-22\"", 22)] // A header can come several times.
    public async Task A_client_without_an_origin_is_taken(string protocols, int draft)
    {
        Task<WebTransportConnection> accepting = AcceptAsync();
        await OpenAsync(Settings);

        await AskAsync([.. s_request[..5], .. protocols.Split('|').Select(value => ("wt-available-protocols", value))]);

        Assert.Equal(draft, (await accepting).Draft.Number);
        Assert.Empty(_origins);
    }

    // "The WebTransport server MUST verify the Origin header to ensure that the specified origin is allowed to access the server in question."
    [Fact]
    public async Task A_page_of_another_origin_is_refused()
    {
        Task<WebTransportConnection> accepting = AcceptAsync(isOriginAllowed: false);
        await OpenAsync(Settings);

        (_, string answer) = await AskAsync(s_request);

        Assert.Equal(":status=403", answer);
        Assert.Equal(Page, (await Assert.ThrowsAsync<OriginRefusedException>(() => accepting)).Origin);
        Assert.Equal((ulong)HttpError.NoError, (await _client.Closed).ErrorCode);
    }

    [Theory]
    [InlineData(Settings, "wt-available-protocols", "\"moqt-16\"", "moqt-16")]
    [InlineData(Settings, "wt-available-protocols", "moqt-22", "moqt-22")] // Not in quotes.
    [InlineData(Settings, "other", "\"moqt-22\"", "")]
    [InlineData("00" + "0400", "wt-available-protocols", "\"moqt-22\"", "datagrams")]
    public async Task A_client_that_cant_speak_with_us_is_refused(string settings, string name, string value, string reason)
    {
        Task<WebTransportConnection> accepting = AcceptAsync();
        await OpenAsync(settings);

        (_, string answer) = await AskAsync([.. s_request[..6], (name, value)]);

        Assert.Equal(":status=400", answer);
        Assert.Contains(reason, (await Assert.ThrowsAsync<MoqtException>(() => accepting)).Message, StringComparison.Ordinal);
    }

    // "If it does not, it SHOULD reply with status code 404".
    [Theory]
    [InlineData(":method=GET|:scheme=https|:authority=localhost|:path=/")]
    [InlineData(":method=CONNECT|:authority=localhost")]
    [InlineData(":method=CONNECT|:scheme=https|:authority=localhost|:path=/|:protocol=websocket")]
    public async Task Other_requests_find_nothing_here(string request)
    {
        Task<WebTransportConnection> accepting = AcceptAsync();
        await OpenAsync(Settings);

        (_, string answer) = await AskAsync(ToHeaders(request));

        Assert.Equal(":status=404", answer);
        await AskAsync(s_request); // Which still works.
        await accepting;
    }

    // One connection carries one session. "HTTP_REQUEST_REJECTED [...] indicates to the client that the server has rejected the request".
    [Fact]
    public async Task A_second_session_is_rejected()
    {
        Task<WebTransportConnection> accepting = AcceptAsync();
        await OpenAsync(Settings);
        await AskAsync(s_request);
        WebTransportConnection session = await accepting;

        QuicException error = await Assert.ThrowsAsync<QuicException>(() => AskAsync(s_request));

        Assert.Equal((ulong)HttpError.RequestRejected, error.ErrorCode);
        Assert.False(session.Closed.IsCompleted);
        await _client.AcceptStreamAsync(Cancel); // The control stream.
        await (await session.OpenStreamAsync(bidirectional: false, priority: 0, Cancel)).WriteAsync(new byte[] { 0xaa }, endStream: false);
        byte[] buffer = new byte[10];
        Assert.Equal(4, await (await _client.AcceptStreamAsync(Cancel)).ReadAsync(buffer));
        Assert.Equal([0x40, 0x54, 0x00, 0xaa], buffer[..4]);
    }

    // RFC 9114, sections 4.2, "HTTP Fields", 4.3, "HTTP Control Data", and 4.3.1, "Request Pseudo-Header Fields".
    [Theory]
    [InlineData(":method=CONNECT|:method=CONNECT|:scheme=https|:authority=localhost|:path=/|:protocol=webtransport")]
    [InlineData(":method=CONNECT|:scheme=https|:authority=localhost|:path=/|origin=https://example.com|:protocol=webtransport")]
    [InlineData(":method=CONNECT|:scheme=https|:authority=localhost|:path=/|:protocol=webtransport|:status=200")]
    [InlineData(":method=CONNECT|:authority=localhost|:path=/|:protocol=webtransport")]
    [InlineData(":method=CONNECT|:scheme=http|:authority=localhost|:path=/|:protocol=webtransport")]
    [InlineData(":method=CONNECT|:scheme=https|:path=/|:protocol=webtransport")]
    [InlineData(":method=CONNECT|:scheme=https|:authority=|:path=/|:protocol=webtransport")]
    [InlineData(":method=CONNECT|:scheme=https|:authority=localhost|:path=|:protocol=webtransport")]
    [InlineData(":method=CONNECT|:scheme=https|:authority=localhost|:path=moq|:protocol=webtransport")]
    [InlineData(":method=CONNECT|:scheme=https|:authority=localhost/a|:path=/|:protocol=webtransport")]
    [InlineData(":method=CONNECT|:scheme=https|:authority=localhost:99999|:path=/|:protocol=webtransport")]
    [InlineData(":method=CONNECT|:scheme=https|:authority=user@localhost|:path=/|:protocol=webtransport")] // "MUST NOT include the deprecated userinfo".
    [InlineData(":scheme=https|:authority=localhost|:path=/")]
    [InlineData(":method=GET|:path=/|Origin=https://example.com")]
    [InlineData(":method=GET|:path=/|a b=1")]
    [InlineData(":method=GET|:path=/|a=1\r\nb: 2")]
    [InlineData(":method=GET|:path=/|a=\0")]
    [InlineData(":method=GET|:path=/|origin=https://example.com\u0085error: hello")] // Another end of a line, which could get into a log.
    [InlineData(":method=GET|:path=/?\u0085error: hello")]
    [InlineData(":method=GET|:path=/|origin=https://example.com|origin=https://example.org")]
    public async Task Malformed_requests_end_the_connection(string request)
    {
        Task<WebTransportConnection> accepting = AcceptAsync();
        await OpenAsync(Settings);

        await Assert.ThrowsAsync<QuicException>(() => AskAsync(ToHeaders(request)));

        Assert.Equal((ulong)HttpError.MessageError, (await _client.Closed).ErrorCode);
        await Assert.ThrowsAsync<QuicException>(() => accepting);
    }

    [Fact]
    public async Task Long_text_of_a_client_is_cut()
    {
        Task<WebTransportConnection> accepting = AcceptAsync(isOriginAllowed: false);
        await OpenAsync(Settings);

        await AskAsync([.. s_request[..5], ("origin", $"https://{new string('a', 10_000)}")]);

        Assert.InRange((await Assert.ThrowsAsync<OriginRefusedException>(() => accepting)).Message.Length, 0, 500);
    }

    [Fact]
    public async Task What_the_application_throws_is_passed_on()
    {
        Task<WebTransportConnection> accepting = WebTransportHandshake.AcceptAsync(_server, new(), _ => throw new FormatException(), Cancel);
        await OpenAsync(Settings);

        await Assert.ThrowsAsync<QuicException>(() => AskAsync(s_request));

        await Assert.ThrowsAsync<FormatException>(() => accepting);
        Assert.True(_client.Closed.IsCompleted);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Waiting_ends_with_the_connection_or_the_time(bool isConnection)
    {
        Task<WebTransportConnection> accepting = AcceptAsync();
        await OpenAsync(Settings);

        if (isConnection)
        {
            await _client.CloseAsync((ulong)HttpError.NoError);
            await Assert.ThrowsAsync<QuicException>(() => accepting);
        }
        else
        {
            await _limit.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => accepting);
            await _client.Closed.WaitAsync(Cancel);
        }
    }

    private static (string, string)[] ToHeaders(string text) =>
        [.. text.Split('|').Select(header => header.Split('=', 2)).Select(parts => (parts[0], parts[1]))];

    private Task<WebTransportConnection> AcceptAsync(bool isOriginAllowed = true) => WebTransportHandshake.AcceptAsync(
        _server,
        new(),
        origin =>
        {
            _origins.Add(origin);
            return isOriginAllowed;
        },
        _limit.Token);

    private async Task OpenAsync(string bytes)
    {
        ITransportStream stream = await _client.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream: false);
    }

    /// <summary>Returns the stream of the request, and the headers of the answer.</summary>
    private async Task<(ITransportStream Stream, string Answer)> AskAsync((string Name, string Value)[] headers)
    {
        ITransportStream stream = await _client.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);
        await stream.WriteAsync(HttpWriter.WriteFrame(HttpFrameType.Headers, HttpHeaders.Write(headers)), endStream: false);
        var reader = new HttpReader(stream.ReadAsync);
        var request = new HttpRequestStream(reader, (await reader.ReadFrameAsync())!.Value);
        return (stream, string.Join(' ', (await request.ReadHeadersAsync(1000))!.Select(header => $"{header.Name}={header.Value}")));
    }
}
