using MoQT.NET.WebTransport;

namespace MoQT.NET.Tests.WebTransport;

// RFC 9114, section 6, "Stream Mapping and Usage", unless a test names something else. The other side is written out here.
public class HttpConnectionTests
{
    private const string Settings = "00" + "0400";

    private readonly InMemoryConnection _peer;
    private readonly InMemoryConnection _here;
    private readonly HttpConnection _connection;
    private readonly TaskCompletionSource<ulong> _request = new();

    public HttpConnectionTests()
    {
        (_peer, _here) = InMemoryConnection.CreatePair();
        _connection = new(_here, AnswerAsync);

        async Task AnswerAsync(ITransportStream stream, HttpRequestStream request, ulong id)
        {
            Assert.Equal([(":method", "CONNECT")], await request.ReadHeadersAsync(100));
            _request.SetResult(id);
        }
    }

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Section 6.2.1, and the WebTransport drafts, section "Establishing a Transport-Capable HTTP/3 Connection".
    [Fact]
    public async Task Both_sides_send_their_settings_first()
    {
        var reader = new HttpReader((await _peer.AcceptStreamAsync(Cancel)).ReadAsync);
        Assert.Equal((ulong)HttpStreamType.Control, await reader.ReadNumberAsync());
        IReadOnlyDictionary<HttpSetting, ulong> settings = await HttpControlStream.ReadSettingsAsync(reader, maxLength: 100);
        Assert.Equal((1ul, 1ul), (settings[HttpSetting.WebTransport02], settings[HttpSetting.WebTransport07]));
        Assert.Equal((1ul, 1ul), (settings[HttpSetting.EnableConnectProtocol], settings[HttpSetting.Datagram]));
        Assert.Equal((ulong)HttpConnection.MaxFrameLength, settings[HttpSetting.MaxFieldSectionSize]);

        Assert.Null(await ReadSessionIdAsync("00" + "0402" + "3301"));
        Assert.Equal(1ul, (await _connection.PeerSettings.WaitAsync(Cancel))[HttpSetting.Datagram]);
    }

    [Fact]
    public async Task Requests_are_passed_on()
    {
        Assert.Null(await ReadSessionIdAsync("01" + "03" + "0000cf", bidirectional: true, id: 8));

        Assert.Equal(8ul, await _request.Task.WaitAsync(Cancel));
    }

    // The WebTransport drafts, sections "Unidirectional Streams" and "Bidirectional Streams".
    [Theory]
    [InlineData("4054" + "04", false)]
    [InlineData("4041" + "04", true)]
    public async Task Streams_of_a_session_name_it(string bytes, bool bidirectional) => Assert.Equal(4ul, await ReadSessionIdAsync(bytes, bidirectional));

    // Also RFC 9204, section 4.2, and the WebTransport drafts, "Session IDs" in the section "WebTransport Features".
    [Theory]
    [InlineData(nameof(HttpError.StreamCreationError), Settings, Settings)]
    [InlineData(nameof(HttpError.StreamCreationError), "02", "02")]
    [InlineData(nameof(HttpError.StreamCreationError), "03", "03")]
    [InlineData(nameof(HttpError.MissingSettings), "00" + "0700")]
    [InlineData(nameof(HttpError.IdError), "4054" + "01")]
    public async Task Wrong_streams_end_the_connection(string error, params string[] streams)
    {
        foreach (string bytes in streams)
        {
            await _connection.RunAsync(ReadSessionIdAsync(bytes));
        }

        await AssertEndsAsync(error);
        Assert.Equal(error, _connection.Error!.Error.ToString());
    }

    [Theory]
    [InlineData(Settings, true)]
    [InlineData(Settings, false)]
    [InlineData("02", true)]
    [InlineData("03", false)]
    public async Task Critical_streams_cant_end(string bytes, bool isReset)
    {
        ITransportStream stream = await _peer.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream: false);
        await _connection.ReadSessionIdAsync(await _here.AcceptStreamAsync(Cancel), id: 0);

        if (isReset)
        {
            stream.Reset((ulong)HttpError.NoError);
        }
        else
        {
            await stream.WriteAsync(default, endStream: true);
        }

        await AssertEndsAsync(nameof(HttpError.ClosedCriticalStream));
    }

    // Section 6.2: which isn't an error of the connection.
    [Fact]
    public async Task Streams_of_unknown_types_are_refused()
    {
        ITransportStream stream = await _peer.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        await stream.WriteAsync(new byte[] { 0x21 }, endStream: false);

        Assert.Null(await _connection.ReadSessionIdAsync(await _here.AcceptStreamAsync(Cancel), id: 0));

        await stream.WritingEnded.WaitAsync(Cancel);
        Assert.False(_peer.Closed.IsCompleted);
    }

    private async Task<ulong?> ReadSessionIdAsync(string bytes, bool bidirectional = false, ulong id = 0)
    {
        ITransportStream stream = await _peer.OpenStreamAsync(bidirectional, priority: 0, Cancel);
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream: false);
        return await _connection.ReadSessionIdAsync(await _here.AcceptStreamAsync(Cancel), id);
    }

    private async Task AssertEndsAsync(string error) => Assert.Equal(error, ((HttpError)(await _peer.Closed.WaitAsync(Cancel)).ErrorCode!).ToString());
}
