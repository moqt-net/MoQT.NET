using MoQT.NET.Quic;
using MoQT.NET.WebTransport;

namespace MoQT.NET.Tests.WebTransport;

// WebTransport over HTTP/3, drafts 02 and 07, unless a test names something else. The other side is written out here.
public class WebTransportConnectionTests
{
    private const string Request = "01" + "03" + "0000cf"; // The method is CONNECT.

    private readonly InMemoryConnection _peer;
    private readonly WebTransportConnection _connection;
    private readonly TestClock _time = new();
    private readonly TaskCompletionSource<(ITransportStream Stream, HttpRequestStream Request, ulong Id)> _request = new();

    public WebTransportConnectionTests()
    {
        (_peer, InMemoryConnection server) = InMemoryConnection.CreatePair();
        _connection = new(server, new() { Time = _time }, AnswerAsync);

        Task AnswerAsync(WebTransportConnection connection, ITransportStream stream, HttpRequestStream request, ulong id)
        {
            _request.SetResult((stream, request, id));
            return Task.CompletedTask;
        }
    }

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Sections "Unidirectional Streams" and "Bidirectional Streams".
    [Theory]
    [InlineData(false, "4054" + "00")]
    [InlineData(true, "4041" + "00")]
    public async Task A_stream_starts_with_its_type_and_the_session(bool bidirectional, string header)
    {
        await StartAsync();
        await _peer.AcceptStreamAsync(Cancel); // The control stream.

        ITransportStream stream = await _connection.OpenStreamAsync(bidirectional, priority: 0, Cancel);
        await stream.WriteAsync(new byte[] { 0xaa }, endStream: false);
        await stream.WriteAsync(new byte[] { 0xbb }, endStream: true);

        ITransportStream there = await _peer.AcceptStreamAsync(Cancel);
        Assert.Equal(header + "aa" + "bb", await ReadHexAsync(there));
    }

    // Section "Buffering Incoming Streams and Datagrams": both can arrive before the session. MoQT relies on the order of the streams.
    [Fact]
    public async Task Streams_and_datagrams_wait_for_the_session()
    {
        await SendAsync("4054" + "00" + "01");
        ITransportStream slow = await SendAsync("40");
        await SendAsync("4054" + "00" + "03", endStream: true);
        Assert.True(_peer.TrySendDatagram(Convert.FromHexString("00" + "aa"), Timeout.InfiniteTimeSpan));

        await StartAsync(isFirst: false);
        await slow.WriteAsync(Convert.FromHexString("54" + "00" + "02"), endStream: true);

        for (byte i = 1; i <= 3; i++)
        {
            byte[] buffer = new byte[10];
            Assert.Equal(1, await (await _connection.AcceptStreamAsync(Cancel)).ReadAsync(buffer));
            Assert.Equal(i, buffer[0]);
        }

        Assert.Equal([0xaa], (await _connection.Datagrams.ReadAsync(Cancel)).ToArray());
    }

    // Section "Buffering Incoming Streams and Datagrams".
    [Theory]
    [InlineData("4054" + "04", false)]
    [InlineData("4041" + "04", true)]
    public async Task Streams_of_another_session_are_refused(string bytes, bool bidirectional)
    {
        await StartAsync();
        ITransportStream stream = await SendAsync(bytes, bidirectional);
        ITransportStream here = await _connection.AcceptStreamAsync(Cancel);

        await Assert.ThrowsAsync<QuicException>(async () => await here.ReadAsync(new byte[1]));

        await stream.WritingEnded.WaitAsync(Cancel);
        if (bidirectional)
        {
            QuicException error = await Assert.ThrowsAsync<QuicException>(async () => await stream.ReadAsync(new byte[1]));
            Assert.Equal((ulong)HttpError.WebTransportStreamRejected, error.ErrorCode);
        }

        Assert.False(_peer.Closed.IsCompleted);
    }

    // RFC 9297, section 2.1, "HTTP/3 Datagrams".
    [Fact]
    public async Task Datagrams_start_with_the_session()
    {
        await StartAsync();

        Assert.True(_connection.TrySendDatagram([0xcc], Timeout.InfiniteTimeSpan));

        Assert.Equal([0x00, 0xcc], (await _peer.Datagrams.ReadAsync(Cancel)).ToArray());
        Assert.Equal(_peer.MaxDatagramSize - 1, _connection.MaxDatagramSize);
    }

    [Fact]
    public async Task Breaking_a_rule_of_http_ends_the_session()
    {
        await StartAsync();

        await SendAsync("00" + "0700");
        await _connection.AcceptStreamAsync(Cancel);

        QuicException reason = await Assert.ThrowsAsync<QuicException>(() => _connection.AcceptStreamAsync(Cancel));
        Assert.Contains("settings", reason.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal((ulong)HttpError.MissingSettings, (await _peer.Closed).ErrorCode);
    }

    // Section "Session Termination".
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Ending_a_session_waits_a_while_for_the_answer(bool isAnswered)
    {
        ITransportStream request = await StartAsync();

        Task<QuicException> closing = _connection.CloseAsync(0x3);

        Assert.Equal("0007" + "6843" + "04" + "00000003", await ReadHexAsync(request));
        Assert.False(_peer.Closed.IsCompleted);
        if (isAnswered)
        {
            await request.WriteAsync(default, endStream: true);
        }
        else
        {
            await _time.WaitForTimerAsync(new MoqtOptions().CloseTimeout);
            _time.Advance(new MoqtOptions().CloseTimeout);
        }

        Assert.True((await closing).IsLocal);
        Assert.Equal((ulong)HttpError.NoError, (await _peer.Closed).ErrorCode);
    }

    [Fact]
    public async Task Ending_a_session_twice_waits_for_the_answer_too()
    {
        ITransportStream request = await StartAsync();
        Task<QuicException> first = _connection.CloseAsync(0x3);

        Task<QuicException> second = _connection.CloseAsync(0x4);

        await ReadHexAsync(request);
        Assert.False(_peer.Closed.IsCompleted);
        Assert.False(second.IsCompleted);
        await request.WriteAsync(default, endStream: true);
        Assert.Same(await first, await second);
    }

    [Fact]
    public async Task The_other_side_can_answer_by_closing_the_connection()
    {
        await StartAsync();
        Task<QuicException> closing = _connection.CloseAsync(0x3);

        await _peer.CloseAsync((ulong)HttpError.NoError);

        Assert.True((await closing).IsLocal);
    }

    // Its streams end too, so this side can notice those first.
    [Theory]
    [InlineData(true)]
    [InlineData(false)] // Which is what Firefox 162 does.
    public async Task If_both_sides_end_a_session_the_other_ones_reason_counts(bool isStillReading)
    {
        ITransportStream request = await StartAsync();
        if (!isStillReading)
        {
            request.StopReading((ulong)HttpError.NoError);
        }

        Task<QuicException> closing = _connection.CloseAsync(0x3);
        Assert.False(closing.IsCompleted);

        await request.WriteAsync(Convert.FromHexString("0007" + "6843" + "04" + "00000005"), endStream: true);

        QuicException reason = await closing;
        Assert.Equal((0x5ul, false), (reason.ErrorCode, reason.IsLocal));
    }

    [Theory]
    [InlineData("0008" + "6843" + "05" + "0000000361", 0x3)]
    [InlineData("0007" + "6843" + "04" + "00000000", 0x0)]
    [InlineData("", 0x0)]
    public async Task The_other_side_can_end_a_session(string bytes, ulong code)
    {
        ITransportStream request = await StartAsync();
        ITransportStream stream = await SendAsync("4054" + "00" + "01");
        ITransportStream here = await _connection.AcceptStreamAsync(Cancel);
        await here.ReadAsync(new byte[1]);
        Task<int> reading = here.ReadAsync(new byte[1]).AsTask();

        await request.WriteAsync(Convert.FromHexString(bytes), endStream: true);

        await Assert.ThrowsAsync<QuicException>(() => _connection.AcceptStreamAsync(Cancel));
        QuicException reason = await _connection.CloseAsync(0x5);
        Assert.Equal((code, false), (reason.ErrorCode, reason.IsLocal));
        QuicException error = await Assert.ThrowsAsync<QuicException>(() => reading);
        Assert.Equal((code, true), (error.ErrorCode, error.IsConnectionLost));
        Assert.Equal((ulong)HttpError.NoError, (await _peer.Closed).ErrorCode);
    }

    // Section "Session Termination": the session's code can get lost if the connection ends at once, so it's unknown here.
    [Theory]
    [InlineData(0x100)] // Which is what Firefox 162 does at times.
    [InlineData(0x101)]
    public async Task The_connection_can_end_before_the_session(ulong code)
    {
        await StartAsync();

        await _peer.CloseAsync(code);

        QuicException reason = await Assert.ThrowsAsync<QuicException>(() => _connection.AcceptStreamAsync(Cancel));
        Assert.Equal((null, false), (reason.ErrorCode, reason.IsLocal));
    }

    // MoQT closes the session as soon as its control stream has ended, which can be before this side hears of the connection's end.
    [Fact]
    public async Task Closing_after_the_connection_has_ended_isnt_the_reason()
    {
        for (int i = 0; i < 100; i++) // Which one comes first is up to the threads.
        {
            (InMemoryConnection peer, InMemoryConnection server) = InMemoryConnection.CreatePair();
            (_, WebTransportConnection session) = await WebTransportPair.ConnectAsync(peer, server);
            ITransportStream stream = await session.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
            await stream.WriteAsync(new byte[1], endStream: false);
            Task<QuicException> closing = CloseAfterAsync(session, stream);

            await peer.CloseAsync((ulong)HttpError.NoError);

            QuicException reason = await closing;
            Assert.Equal((null, false), (reason.ErrorCode, reason.IsLocal));
        }

        static async Task<QuicException> CloseAfterAsync(WebTransportConnection session, ITransportStream stream)
        {
            await stream.WritingEnded;
            return await session.CloseAsync(0x3);
        }
    }

    [Fact]
    public async Task The_other_side_can_cancel_a_session()
    {
        ITransportStream request = await StartAsync();

        request.Reset(0x10c);

        Assert.Null((await Assert.ThrowsAsync<QuicException>(() => _connection.AcceptStreamAsync(Cancel))).ErrorCode);
        Assert.Equal((ulong)HttpError.NoError, (await _peer.Closed).ErrorCode);
    }

    private static async Task<string> ReadHexAsync(ITransportStream stream)
    {
        byte[] bytes = new byte[1000];
        int length = 0;
        while (await stream.ReadAsync(bytes.AsMemory(length)) is > 0 and int count)
        {
            length += count;
        }

        return Convert.ToHexStringLower(bytes.AsSpan(0, length));
    }

    private async Task<ITransportStream> SendAsync(string bytes, bool bidirectional = false, bool endStream = false)
    {
        ITransportStream stream = await _peer.OpenStreamAsync(bidirectional, priority: 0, Cancel);
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream);
        return stream;
    }

    /// <summary>Starts a session without the other streams that a client opens. Returns the other side of its request.</summary>
    private async Task<ITransportStream> StartAsync(bool isFirst = true)
    {
        ITransportStream there = await SendAsync(Request, bidirectional: true);
        (ITransportStream stream, HttpRequestStream request, ulong id) = await _request.Task.WaitAsync(Cancel);
        Assert.Equal([(":method", "CONNECT")], await request.ReadHeadersAsync(100));
        _connection.Start(stream, request, id, MoqtDraft.Draft22);
        if (isFirst)
        {
            await _connection.AcceptStreamAsync(Cancel); // Which the session sees too, and lets go.
        }

        return there;
    }
}
