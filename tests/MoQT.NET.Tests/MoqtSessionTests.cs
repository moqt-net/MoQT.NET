using System.Text;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Session initialization", unless a test names another one.
public class MoqtSessionTests
{
    private const string Setup = "af000000";

    private InMemoryConnection _client;
    private InMemoryConnection _server;

    public MoqtSessionTests() => (_client, _server) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Draft 23, section "Track Naming": offering or subscribing to an empty name fails before anything is sent, so the session goes on.
    [Fact]
    public async Task Draft_23_refuses_an_empty_track_name_before_sending()
    {
        (_client, _server) = InMemoryConnection.CreatePair(23);
        _ = MoqtSession.StartAsync(_server, isServer: true, new(), Cancel);
        MoqtSession client = await MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);

        await Assert.ThrowsAsync<InvalidOperationException>(() => client.SubscribeAsync(new TrackName(["ns"], ""), cancellationToken: Cancel));
        await Assert.ThrowsAsync<InvalidOperationException>(() => client.PublishAsync(new PublishedTrack(new TrackName(["ns"], "")), Cancel));
        Assert.False(client.Closed.IsCompleted); // The session is still open.
    }

    [Fact]
    public async Task A_control_stream_is_one_way_and_starts_with_the_setup_message()
    {
        _ = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);

        ITransportStream stream = await _server.AcceptStreamAsync(Cancel);

        Assert.False(stream.IsBidirectional);
        Assert.Equal(SetupMessage.Type, await new TransportReader(stream, MoqtDraft.Draft22).ReadNumberAsync());
    }

    // The last three lines are from the section "SETUP": a server must not send a path or an authority, not even an empty one.
    // The application gets the exact code of draft 23. On the wire, the drafts before it only have PROTOCOL_VIOLATION, 0x3, for those from 0x200.
    [Theory]
    [InlineData("04", 0x200)] // Section "Unidirectional Streams": an unknown type.
    [InlineData("", 0x200)] // No type at all.
    [InlineData("af0000", 0x300)] // Ends inside the setup message.
    [InlineData(Setup, 0x306)] // Ends after it, though "A control stream MUST NOT be closed".
    [InlineData(Setup + "3f0000", 0x303)] // Section "Control Messages": an unknown type.
    [InlineData("af0000020100", 0x8)]
    [InlineData("af00000401022f61", 0x8)]
    [InlineData("af0000020500", 0x19)]
    public async Task Breaking_a_rule_closes_the_session(string bytes, ulong code)
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);

        await SendAsync(bytes, endStream: true);

        Assert.Equal(code >= 0x200 ? 0x3 : code, (await _server.Closed.WaitAsync(Cancel)).ErrorCode);
        Exception? reason = await Record.ExceptionAsync(async () => throw await (await connecting).Closed);
        Assert.Equal(code, Assert.IsType<SessionException>(reason).ErrorCode);
    }

    // Section "SETUP": the authority and path follow RFC 3986 as in moqt://authority/path?query, and the host can't be empty.
    [Theory]
    [InlineData("a.example:4443", "/live/%C3%A9?token=a/b?c", null)]
    [InlineData("user@[2001:db8::1]:443", "", null)]
    [InlineData("192.0.2.1:", "?x", null)]
    [InlineData(null, null, null)]
    [InlineData("a", "live", 0x9ul)]
    [InlineData("a", "/a b", 0x9ul)]
    [InlineData("a", "/a#b", 0x9ul)]
    [InlineData("a", "/%4", 0x9ul)]
    [InlineData("a", "/é", 0x9ul)]
    [InlineData("a", "/\n", 0x9ul)]
    [InlineData("a", "/\uFFFD", 0x9ul)] // What bytes that aren't UTF-8 are read as.
    [InlineData("", "/", 0x1Aul)]
    [InlineData(":443", "/", 0x1Aul)]
    [InlineData("a:b", "/", 0x1Aul)]
    [InlineData("a/b", "/", 0x1Aul)]
    [InlineData("[::1", "/", 0x1Aul)]
    [InlineData("a\n", "/", 0x1Aul)]
    [InlineData("a:99999", "/?token=secret", 0x19ul)] // The syntax is right, but nothing can have these addresses.
    [InlineData("[::::]", "/?token=secret", 0x19ul)]
    [InlineData("a%20b", "/?token=secret", 0x19ul)]
    public async Task A_client_has_to_send_the_parts_of_a_valid_uri(string? authority, string? path, ulong? code)
    {
        _ = MoqtSession.StartAsync(_client, isServer: false, new(authority, path), Cancel);
        Task<MoqtSession> accepting = MoqtSession.StartAsync(_server, isServer: true, new(), Cancel);

        Exception? error = await Record.ExceptionAsync(() => accepting);

        Assert.Equal(code, (ulong?)(error as SessionException)?.Error);
        if (code is not null)
        {
            Assert.Equal(code, (await _client.Closed.WaitAsync(Cancel)).ErrorCode);
            Assert.DoesNotContain("secret", error!.ToString(), StringComparison.Ordinal); // An error can get into a log.
        }
    }

    // Section "Native QUIC": "the `authority`, `path-abempty` and `query` portions of the URI are transmitted in Setup Options".
    // A token in the query has to stay as it is.
    [Theory]
    [InlineData("example.com:4443", "/a/../b?token=%2f%41+%20~&x=", "moqt://example.com:4443", "/a/../b", "?token=%2f%41+%20~&x=")]
    [InlineData("user@[2001:db8::1]:443", "", "moqt://[2001:db8::1]:443", "", "")]
    [InlineData("192.0.2.1:", "?x", "moqt://192.0.2.1", "", "?x")]
    [InlineData("example.com", null, "moqt://example.com", "", "")]
    [InlineData(null, "/a", null, null, null)]
    [InlineData(null, null, null, null, null)]
    public async Task A_server_knows_which_address_the_client_asked_for(string? authority, string? path, string? server, string? localPath, string? query)
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(authority, path), Cancel);
        MoqtSession session = await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel);

        Uri? address = session.RequestedAddress;

        Assert.Equal((server, localPath, query), (address is null ? null : $"{address.Scheme}://{address.Authority}", address?.AbsolutePath, address?.Query));
        Assert.Null(session.Origin);
        Assert.Null((await connecting).RequestedAddress);
    }

    [Fact]
    public async Task Resetting_the_control_stream_closes_the_session()
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        InMemoryStream stream = await SendAsync(Setup);
        await connecting; // By then the message has been read. Resetting drops what hasn't.

        stream.Reset(0);

        Assert.Equal(0x3ul, (await _server.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    // Section "Session initialization": "A control stream MUST NOT be closed", which either side could do.
    [Fact]
    public async Task Not_reading_the_control_stream_closes_the_session()
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        await SendAsync(Setup);
        MoqtSession session = await connecting;

        (await _server.AcceptStreamAsync(Cancel)).StopReading(0);

        Assert.Equal(0x3ul, (await _server.Closed.WaitAsync(TimeSpan.FromSeconds(4), Cancel)).ErrorCode);
        Assert.IsType<SessionException>(await session.Closed);
    }

    [Fact]
    public async Task A_second_control_stream_closes_the_session()
    {
        _ = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);

        await SendAsync(Setup);
        await SendAsync(Setup);

        Assert.Equal(0x3ul, (await _server.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    // Section "GOAWAY": an endpoint that gets one "SHOULD NOT initiate new requests". GOING_AWAY is 0x6. In draft 18 it ends with a request ID.
    [Theory]
    [InlineData(22, "10000a" + "08" + "6d6f71743a2f2f62" + "05", "moqt://b")]
    [InlineData(22, "10000b" + "09" + "68747470733a2f2f62" + "05", "https://b")]
    [InlineData(18, "10000b" + "08" + "6d6f71743a2f2f62" + "05" + "02", "moqt://b")]
    public async Task The_other_side_can_ask_for_a_new_session(int draft, string goaway, string address)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);

        await SendAsync(Setup + goaway);

        MoqtSession session = await connecting;
        Assert.Equal(new GoawayMessage(address, Timeout: 5), await session.Goaway.WaitAsync(Cancel));
        Assert.Equal(new Uri(address), await session.GoingAway.WaitAsync(Cancel));
        RequestException refusal = await Assert.ThrowsAsync<RequestException>(() => session.RequestTrackAsync(new(["a"], "b"), new(), Cancel));
        Assert.Equal(0x6ul, (ulong)refusal.Error);
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "GOAWAY": "If the URI is zero bytes long, the current URI is reused instead."
    // The other side writes it, so an application mustn't get one that it can't connect to.
    [Theory]
    [InlineData("")]
    [InlineData("x")]
    [InlineData("/x")]
    [InlineData("http://b")]
    [InlineData("file:///x")]
    [InlineData("moqt:///x")]
    public async Task Without_a_usable_address_the_new_session_is_at_the_same_server(string address)
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        await SendAsync(Setup + $"10{address.Length + 2:x4}{address.Length:x2}{Convert.ToHexString(Encoding.ASCII.GetBytes(address))}00");

        Assert.Null(await (await connecting).GoingAway.WaitAsync(Cancel));
    }

    // Section "GOAWAY". A server can't be sent to another URI, and in draft 18 the request ID has to be one of the receiver's.
    [Theory]
    [InlineData(22, false, "100002" + "0000" + "100002" + "0000", 0x3)]
    [InlineData(22, false, "100003" + "0000" + "02", 0x3)]
    [InlineData(22, true, "100003" + "0161" + "00", 0x3)]
    [InlineData(18, false, "100002" + "0000", 0x3)]
    [InlineData(18, false, "100003" + "0000" + "01", 0x4)]
    [InlineData(18, true, "100003" + "0000" + "02", 0x4)]
    public async Task A_wrong_goaway_closes_the_session(int draft, bool isServer, string goaway, ulong code)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        _ = MoqtSession.StartAsync(_client, isServer, new(), Cancel);

        await SendAsync(Setup + goaway);

        Assert.Equal(code, (await _server.Closed.WaitAsync(TimeSpan.FromSeconds(4), Cancel)).ErrorCode);
    }

    // Section "Session Migration": "The sender closes the session with a GOAWAY_TIMEOUT if the peer doesn't close the session". That's 0x10.
    [Theory]
    [InlineData(20, false, 0x10)]
    [InlineData(5000, true, 0x0)]
    [InlineData(null, true, 0x0)] // "A value of 0 indicates the sender has no specific timeout".
    public async Task A_session_ends_some_time_after_a_goaway(int? milliseconds, bool closes, ulong code)
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        await SendAsync(Setup);
        MoqtSession session = await connecting;

        Task leaving = session.GoAwayAsync(milliseconds is { } limit ? TimeSpan.FromMilliseconds(limit) : null);
        if (closes)
        {
            var reader = new TransportReader(await _server.AcceptStreamAsync(Cancel), MoqtDraft.Draft22);
            while (await reader.ReadNumberAsync() != GoawayMessage.Type)
            {
                await reader.ReadBodyAsync(); // The setup message comes first.
            }

            Assert.False(leaving.IsCompleted);
            await _server.CloseAsync(0);
        }

        await leaving.WaitAsync(TimeSpan.FromSeconds(4), Cancel);
        Exception reason = await session.Closed;
        Assert.Equal(code, closes ? ((QuicException)reason).ErrorCode : (ulong)((SessionException)reason).Error);
    }

    // Section "GOAWAY": a client's has no URI, nobody's is longer than 8,192 bytes, and there is only one.
    [Fact]
    public async Task A_goaway_that_breaks_a_rule_isnt_sent()
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        Task<MoqtSession> accepting = MoqtSession.StartAsync(_server, isServer: true, new(), Cancel);
        (MoqtSession client, MoqtSession server) = (await connecting, await accepting);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.GoAwayAsync(newServer: new("moqt://b")));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => server.GoAwayAsync(newServer: new("moqt://b/" + new string('a', 8184))));
        await Assert.ThrowsAsync<ArgumentException>(() => server.GoAwayAsync(newServer: new("http://b")));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => server.GoAwayAsync(TimeSpan.Zero)); // Which would mean no limit to the other side.
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => server.GoAwayAsync(TimeSpan.FromDays(30)));
        _ = server.GoAwayAsync(newServer: new("moqt://b/" + new string('a', 8183)));
        await Assert.ThrowsAsync<InvalidOperationException>(() => server.GoAwayAsync());

        Assert.Equal(8192, (await client.Goaway.WaitAsync(Cancel)).Uri.Length);
        Assert.False(server.Goaway.IsCompleted);
    }

    [Fact]
    public async Task Starting_fails_with_the_code_that_the_other_side_closed_with()
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);

        await _server.CloseAsync((ulong)SessionError.InvalidPath);

        Assert.Equal((ulong)SessionError.InvalidPath, (await Assert.ThrowsAsync<QuicException>(() => connecting)).ErrorCode);
    }

    [Fact]
    public async Task Giving_up_on_starting_closes_the_connection()
    {
        using var giveUp = new CancellationTokenSource();
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), giveUp.Token);

        await giveUp.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => connecting);
        Assert.Equal(0ul, (await _server.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    // Section "Session Termination Error Codes": INTERNAL_ERROR is 0x1.
    [Fact]
    public async Task A_fault_of_our_own_closes_the_session_and_is_the_reason()
    {
        var fault = new InvalidOperationException();

        MoqtException reason = await Assert.ThrowsAnyAsync<MoqtException>(
            () => MoqtSession.StartAsync(new FaultyConnection(_client, fault), isServer: false, new(), Cancel));

        Assert.Same(fault, reason.InnerException);
        Assert.Equal(0x1ul, reason.ErrorCode);
        Assert.Equal(0x1ul, (await _server.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    private async Task<InMemoryStream> SendAsync(string bytes, bool endStream = false)
    {
        var stream = (InMemoryStream)await _server.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream);
        return stream;
    }

    private sealed class FaultyConnection(ITransportConnection inner, Exception fault) : ITransportConnection
    {
        public MoqtDraft Draft => inner.Draft;

        public int MaxDatagramSize => inner.MaxDatagramSize;

        public ChannelReader<ReadOnlyMemory<byte>> Datagrams => inner.Datagrams;

        public DatagramPool Pool => inner.Pool;

        public Task<ITransportStream> OpenStreamAsync(bool bidirectional, ushort priority, CancellationToken cancellationToken) =>
            Task.FromException<ITransportStream>(fault);

        public Task<ITransportStream> AcceptStreamAsync(CancellationToken cancellationToken) => inner.AcceptStreamAsync(cancellationToken);

        public bool TrySendDatagram(ReadOnlySpan<byte> bytes, TimeSpan maxWait) => inner.TrySendDatagram(bytes, maxWait);

        public MoqtStatistics GetStatistics() => inner.GetStatistics();

        public Task<QuicException> CloseAsync(ulong errorCode) => inner.CloseAsync(errorCode);
    }
}
