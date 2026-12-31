using MoQT.NET.Quic;
using MoQT.NET.WebTransport;

namespace MoQT.NET.Tests.WebTransport;

// WebTransport over HTTP/3, drafts 02 and 07, section "Creating a New Session", unless a test names something else. The server is written out here.
public class WebTransportConnectTests
{
    private const string Settings = "00" + "0407" + "3301" + "ab60374201";

    private static readonly (string, string)[] s_answer = [(":status", "200"), ("wt-protocol", "\"moqt-18\"")];

    private readonly InMemoryConnection _client;
    private readonly InMemoryConnection _server;
    private readonly CancellationTokenSource _limit = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);

    public WebTransportConnectTests() => (_client, _server) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Draft 15 names the drafts "in preference order". Draft 02 has the header with its number, "for each version of the draft supported".
    [Fact]
    public async Task A_client_asks_for_an_address_and_gets_a_session_with_the_draft_that_the_server_chose()
    {
        Task<WebTransportConnection> connecting = ConnectAsync();
        await OpenAsync(Settings);
        (ITransportStream stream, List<(string, string)> request) = await AcceptRequestAsync();
        Assert.Equal(
            [
                (":method", "CONNECT"), (":scheme", "https"), (":authority", "example.com:4443"), (":path", "/moq?token=1"), (":protocol", "webtransport"),
                ("sec-webtransport-http3-draft02", "1"), ("wt-available-protocols", "\"moqt-22\", \"moqt-18\""),
            ],
            request);

        await AnswerAsync(stream, s_answer);

        WebTransportConnection session = await connecting;
        Assert.Equal(MoqtDraft.Draft18, session.Draft);
        Assert.Null(session.RequestedAddress);
        await (await session.OpenStreamAsync(bidirectional: true, priority: 0, Cancel)).WriteAsync(new byte[] { 0xaa }, endStream: false);
        byte[] buffer = new byte[10];
        Assert.Equal(4, await (await _server.AcceptStreamAsync(Cancel)).ReadAsync(buffer));
        Assert.Equal([0x40, 0x41, 0x00, 0xaa], buffer[..4]);
        await stream.WriteAsync(HttpWriter.WriteClose(7, "over"), endStream: true);
        Assert.Equal(7ul, (await session.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    // "The client MUST NOT send a WebTransport request until it has received the setting indicating WebTransport support from the server."
    [Theory]
    [InlineData("00" + "0407" + "3301" + "ab60374201", true)] // Draft 02
    [InlineData("00" + "040b" + "3301" + "c0000000c671706a01", true)] // Draft 07
    [InlineData("00" + "0402" + "3301", false)]
    [InlineData("00" + "0407" + "3301" + "ab60374200", false)]
    [InlineData("00" + "0405" + "ab60374201", false)] // "Both the client and the server MUST indicate support for HTTP/3 datagrams".
    public async Task Only_servers_with_webtransport_are_asked(string settings, bool isAsked)
    {
        Task<WebTransportConnection> connecting = ConnectAsync();
        await _server.AcceptStreamAsync(Cancel); // The control stream.
        Task<ITransportStream> asking = _server.AcceptStreamAsync(Cancel);
        Assert.False(asking.IsCompleted);

        await OpenAsync(settings);

        if (isAsked)
        {
            Assert.True((await asking).IsBidirectional);
            await _server.CloseAsync((ulong)HttpError.NoError);
            await Assert.ThrowsAsync<QuicException>(() => connecting);
        }
        else
        {
            Assert.Contains("WebTransport", (await Assert.ThrowsAsync<MoqtException>(() => connecting)).Message, StringComparison.Ordinal);
            await Assert.ThrowsAsync<QuicException>(() => asking);
        }
    }

    // "The user agent MUST NOT automatically follow such redirects".
    [Theory]
    [InlineData("302")]
    [InlineData("403")]
    [InlineData("404")]
    [InlineData("429")]
    public async Task The_error_says_which_status_the_server_answered(string status)
    {
        Task<WebTransportConnection> connecting = ConnectAsync();
        await OpenAsync(Settings);

        await AnswerAsync((await AcceptRequestAsync()).Stream, (":status", status), ("location", "https://example.org/"), s_answer[1]);

        Assert.Contains(status, (await Assert.ThrowsAsync<MoqtException>(() => connecting)).Message, StringComparison.Ordinal);
        Assert.Equal((ulong)HttpError.NoError, (await _server.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    // RFC 9114, section 4.1: "zero or more interim HTTP responses" can come before the answer. "Any response in the 2xx range" accepts the session.
    [Fact]
    public async Task Other_answers_can_come_first()
    {
        Task<WebTransportConnection> connecting = ConnectAsync();
        await OpenAsync(Settings);
        ITransportStream stream = (await AcceptRequestAsync()).Stream;

        await AnswerAsync(stream, (":status", "103"));
        await AnswerAsync(stream, (":status", "110"), ("a", "b"));
        await AnswerAsync(stream, (":status", "204"), ("wt-protocol", "\"moqt-22\";a=1"));

        Assert.Equal(MoqtDraft.Draft22, (await connecting).Draft);
    }

    // Draft 15, section "Application Protocol Negotiation": a client that needs a protocol has to close the session if the server names none, or another one.
    [Theory]
    [InlineData("wt-protocol", "\"moqt-23\"")] // Known here, but not offered.
    [InlineData("wt-protocol", "moqt-22")] // Not in quotes.
    [InlineData("other", "\"moqt-22\"")]
    public async Task A_server_has_to_choose_a_draft_that_was_offered(string name, string value)
    {
        Task<WebTransportConnection> connecting = ConnectAsync();
        await OpenAsync(Settings);

        await AnswerAsync((await AcceptRequestAsync()).Stream, (":status", "200"), (name, value));

        Assert.Contains("draft", (await Assert.ThrowsAsync<MoqtException>(() => connecting)).Message, StringComparison.Ordinal);
        await _server.Closed.WaitAsync(Cancel);
    }

    // RFC 9114, section 4.3.2: every answer has exactly one status. RFC 9110, section 15: that's "a three-digit integer code".
    [Theory]
    [InlineData("a=b")]
    [InlineData(":status=200|:status=200")]
    [InlineData(":status=20")]
    [InlineData(":status=2\n0")]
    public async Task Malformed_answers_end_the_connection(string answer)
    {
        Task<WebTransportConnection> connecting = ConnectAsync();
        await OpenAsync(Settings);

        await AnswerAsync((await AcceptRequestAsync()).Stream, [.. answer.Split('|').Select(header => header.Split('=')).Select(parts => (parts[0], parts[1]))]);

        await Assert.ThrowsAsync<HttpException>(() => connecting);
        Assert.Equal((ulong)HttpError.MessageError, (await _server.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_server_can_end_the_request_without_an_answer(bool isReset)
    {
        Task<WebTransportConnection> connecting = ConnectAsync();
        await OpenAsync(Settings);
        ITransportStream stream = (await AcceptRequestAsync()).Stream;

        if (isReset)
        {
            stream.Reset((ulong)HttpError.RequestRejected);
        }
        else
        {
            await stream.WriteAsync(default, endStream: true);
        }

        await Assert.ThrowsAnyAsync<MoqtException>(() => connecting);
        await _server.Closed.WaitAsync(Cancel);
    }

    // RFC 9114, section 6.1: "Clients MUST treat receipt of a server-initiated bidirectional stream as a connection error of type H3_STREAM_CREATION_ERROR",
    // apart from those that an extension like WebTransport adds.
    [Fact]
    public async Task A_server_cant_send_requests()
    {
        Task<WebTransportConnection> connecting = ConnectAsync();

        ITransportStream stream = await _server.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);
        await stream.WriteAsync(HttpWriter.WriteFrame(HttpFrameType.Headers, HttpHeaders.Write((":method", "GET"))), endStream: false);

        Assert.Equal((ulong)HttpError.StreamCreationError, (await _server.Closed.WaitAsync(Cancel)).ErrorCode);
        await Assert.ThrowsAsync<QuicException>(() => connecting);
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task Waiting_ends_with_the_connection_or_the_time(bool isAsked, bool isConnection)
    {
        Task<WebTransportConnection> connecting = ConnectAsync();
        if (isAsked)
        {
            await OpenAsync(Settings);
            await AcceptRequestAsync();
        }

        if (isConnection)
        {
            await _server.CloseAsync((ulong)HttpError.NoError);
            await Assert.ThrowsAsync<QuicException>(() => connecting);
        }
        else
        {
            await _limit.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => connecting);
            await _server.Closed.WaitAsync(Cancel);
        }
    }

    private static async Task AnswerAsync(ITransportStream stream, params (string, string)[] headers) =>
        await stream.WriteAsync(HttpWriter.WriteFrame(HttpFrameType.Headers, HttpHeaders.Write(headers)), endStream: false);

    private Task<WebTransportConnection> ConnectAsync() => WebTransportHandshake.ConnectAsync(
        _client, new("example.com:4443", "/moq?token=1"), new() { Drafts = [MoqtDraft.Draft18, MoqtDraft.Draft22] }, _limit.Token);

    private async Task OpenAsync(string bytes)
    {
        ITransportStream stream = await _server.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream: false);
    }

    private async Task<(ITransportStream Stream, List<(string, string)> Headers)> AcceptRequestAsync()
    {
        ITransportStream stream = await _server.AcceptStreamAsync(Cancel);
        while (!stream.IsBidirectional)
        {
            stream = await _server.AcceptStreamAsync(Cancel); // The control stream comes first.
        }

        return (stream, (await new HttpRequestStream(new(stream.ReadAsync)).ReadHeadersAsync(1000))!);
    }
}
