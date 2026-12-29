using MoQT.NET.Quic;
using MoQT.NET.WebTransport;

namespace MoQT.NET.Tests.WebTransport;

// WebTransport over HTTP/3, drafts 02 and 07.
public class WebTransportStreamTests
{
    private const ulong Code5 = 0x52e4a40fa8e0;

    private readonly InMemoryConnection _here;
    private readonly InMemoryConnection _peer;

    public WebTransportStreamTests() => (_here, _peer) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Section "Resetting Data Streams", with its pseudocode.
    [Theory]
    [InlineData(0x0, 0x52e4a40fa8db)]
    [InlineData(0x1d, 0x52e4a40fa8f8)]
    [InlineData(0x1e, 0x52e4a40fa8fa)] // 0x52e4a40fa8f9 is reserved.
    [InlineData(0xff, 0x52e4a40fa9e2)]
    [InlineData(0xffffffff, 0x52e5ac983162)]
    public void Codes_have_a_range_of_their_own(ulong code, ulong http)
    {
        Assert.Equal(http, WebTransportError.ToHttp(code));
        Assert.Equal(code, WebTransportError.FromHttp(http));
    }

    [Theory]
    [InlineData(null)]
    [InlineData(0x52e4a40fa8daul)]
    [InlineData(0x52e4a40fa8f9ul)]
    [InlineData(0x52e5ac983163ul)]
    public void Other_codes_mean_nothing_to_a_session(ulong? http) => Assert.Null(WebTransportError.FromHttp(http));

    // Sections "Unidirectional Streams" and "Bidirectional Streams".
    [Fact]
    public async Task A_header_goes_out_with_the_first_bytes()
    {
        var stream = new WebTransportStream(await _here.OpenStreamAsync(bidirectional: false, priority: 0, Cancel), e => e, header: [1, 2]);
        ITransportStream there = await _peer.AcceptStreamAsync(Cancel);
        byte[] buffer = new byte[10];

        await stream.WriteAsync(new byte[] { 3 }, endStream: false);
        Assert.Equal(3, await there.ReadAsync(buffer));
        Assert.Equal([1, 2, 3], buffer[..3]);

        await stream.WriteAsync(new byte[] { 4 }, endStream: true);
        Assert.Equal(1, await there.ReadAsync(buffer));
        Assert.Equal(4, buffer[0]);
    }

    [Fact]
    public async Task Errors_are_translated()
    {
        var stream = new WebTransportStream(await _here.OpenStreamAsync(bidirectional: true, priority: 0, Cancel), e => new("Translated.", WebTransportError.FromHttp(e.ErrorCode)));
        ITransportStream there = await _peer.AcceptStreamAsync(Cancel);

        there.Reset(Code5);
        there.StopReading(Code5);

        Assert.Equal(5ul, (await Assert.ThrowsAsync<QuicException>(async () => await stream.ReadAsync(new byte[1]))).ErrorCode);
        await stream.WritingEnded.WaitAsync(Cancel);
        Assert.Equal("Translated.", (await Assert.ThrowsAsync<QuicException>(async () => await stream.WriteAsync(new byte[1], endStream: false))).Message);
    }

    // A session can give up on a stream before anyone knows whose it is. If that's one of HTTP/3 itself, it has to go on.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Only_streams_of_the_session_can_be_read_and_cancelled(bool belongs)
    {
        ITransportStream there = await _peer.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);
        await there.WriteAsync(new byte[1], endStream: false);
        var whose = new TaskCompletionSource<bool>();
        var stream = new WebTransportStream(await _here.AcceptStreamAsync(Cancel), e => e, belongs: whose.Task);
        Task<int> reading = stream.ReadAsync(new byte[1]).AsTask();
        Assert.False(reading.IsCompleted);

        whose.SetResult(belongs);
        if (belongs)
        {
            Assert.Equal(1, await reading);
        }
        else
        {
            await Assert.ThrowsAsync<QuicException>(() => reading);
        }

        stream.StopReading(5);
        stream.Reset(5);

        Assert.Equal(belongs, there.WritingEnded.IsCompleted);
        if (belongs)
        {
            Assert.Equal(Code5, (await Assert.ThrowsAsync<QuicException>(async () => await there.ReadAsync(new byte[1]))).ErrorCode);
        }
    }

    // RFC 9297, section 2.1, "HTTP/3 Datagrams": they start with a quarter of the session's ID.
    [Theory]
    [InlineData("01" + "aa", true)]
    [InlineData("4001" + "aa", true)]
    [InlineData("00" + "aa", false)]
    [InlineData("40", false)]
    [InlineData("", false)]
    public void Datagrams_name_their_session(string bytes, bool isTaken)
    {
        var datagrams = new WebTransportDatagrams(_here.Datagrams, _here.Pool, sessionId: 4);
        Assert.True(_peer.TrySendDatagram(Convert.FromHexString(bytes), Timeout.InfiniteTimeSpan));
        Assert.True(_peer.TrySendDatagram([0x01, 0xbb], Timeout.InfiniteTimeSpan));

        Assert.True(datagrams.TryRead(out ReadOnlyMemory<byte> datagram));
        Assert.Equal([isTaken ? (byte)0xaa : (byte)0xbb], datagram.ToArray());
    }
}
