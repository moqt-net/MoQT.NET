using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Subscriptions", unless a test names another one. The server is played by hand.
public class SubscriptionTests
{
    private const string Setup = "af000000";
    private const string Subscribe = "030007" + "00" + "010161" + "0162" + "00"; // The track a--b.
    private const string SubscribeOk = "040002" + "07" + "00";

    private static readonly TrackName s_track = new(["a"], "b");

    private readonly InMemoryConnection _client;
    private readonly InMemoryConnection _server;

    public SubscriptionTests() => (_client, _server) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Section "Bidirectional Request Streams": "Each endpoint increments its Request ID by 2 for each new request."
    [Theory]
    [InlineData(false, "00", "02")]
    [InlineData(true, "01", "03")]
    public async Task Each_request_has_its_own_stream_and_number(bool isServer, string first, string second)
    {
        MoqtSession session = await StartAsync(isServer);

        foreach (string id in new[] { first, second })
        {
            Task<Subscription> subscribing = session.SubscribeAsync(s_track, new(), Cancel);
            ITransportStream request = await AcceptRequestAsync("030007" + id + Subscribe[8..]);
            await SendAsync(request, "040006" + "07" + "010809" + "0e05");

            SubscribeOkMessage answer = (await subscribing).Answer;
            Assert.Equal((7ul, (ulong?)9), (answer.TrackAlias, answer.Parameters.Expires));
        }
    }

    [Theory]
    [InlineData("050005" + "1000" + "026e6f", RequestError.DoesNotExist)]
    [InlineData("", RequestError.InternalError)] // Section "Graceful Request Stream Closure": ending it too early.
    public async Task A_request_can_fail_while_the_session_goes_on(string answer, object error)
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.SubscribeAsync(s_track, new(), Cancel);

        ITransportStream request = await AcceptRequestAsync(Subscribe);

        await SendAsync(request, answer, endStream: true);

        Assert.Equal(error, (await Assert.ThrowsAsync<RequestException>(() => subscribing)).Error.ErrorCode);
        Assert.Equal(0, await ReadAsync(request));
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Request Cancellation and Rejection": whoever answers can also stop reading, which doesn't hide the answer.
    [Fact]
    public async Task A_refusal_keeps_its_reason_when_the_other_side_stops_reading()
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.SubscribeAsync(s_track, new(), Cancel);
        ITransportStream request = await AcceptRequestAsync(Subscribe);

        await StopReadingAsync(request);
        await SendAsync(request, "050005" + "1000" + "026e6f", endStream: true);

        Assert.Equal(RequestError.DoesNotExist, (await Assert.ThrowsAsync<RequestException>(() => subscribing)).Error.ErrorCode);
        Assert.False(session.Closed.IsCompleted);
    }

    [Fact]
    public async Task An_answer_is_read_even_if_the_request_couldnt_be_sent()
    {
        var request = new RequestStream(await _client.OpenStreamAsync(bidirectional: true, priority: 0, Cancel));
        ITransportStream other = await _server.AcceptStreamAsync(Cancel);
        await StopReadingAsync(other);
        await SendAsync(other, "050005" + "1000" + "026e6f");

        new SubscribeMessage(0, s_track, new()).Write(request.Writer, MoqtDraft.Draft22);
        await request.SendAsync();

        Assert.Equal(RequestErrorMessage.Type, (await request.ReadAsync()).Type);
    }

    // Section "Request Cancellation and Rejection". CANCELLED is 0x1.
    [Fact]
    public async Task Giving_up_on_an_answer_cancels_the_request()
    {
        using var giveUp = new CancellationTokenSource();
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.SubscribeAsync(s_track, new(), giveUp.Token);
        ITransportStream request = await AcceptRequestAsync(Subscribe);

        await giveUp.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => subscribing);
        Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(request))).ErrorCode);
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Mandatory Track Properties": types 0x4000 to 0x7FFF. "the subscriber MUST cancel the subscription".
    [Theory]
    [InlineData("040006" + "0700" + "bfff" + "01aa", false)]
    [InlineData("040006" + "0700" + "c04000" + "00", true)]
    [InlineData("040007" + "0700" + "c07fff" + "01aa", true)]
    [InlineData("040006" + "0700" + "c08000" + "00", false)]
    public async Task A_track_with_a_mandatory_property_is_cancelled(string answer, bool isMandatory)
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.SubscribeAsync(s_track, new(), Cancel);
        ITransportStream request = await AcceptRequestAsync(Subscribe);

        await SendAsync(request, answer);

        Assert.Equal(isMandatory, await Record.ExceptionAsync(() => subscribing) is NotSupportedException);
        Assert.False(session.Closed.IsCompleted);
    }

    [Fact]
    public async Task Cancelling_a_subscription_ends_it()
    {
        (_, Subscription subscription, ITransportStream request) = await SubscribeAsync();

        subscription.Cancel();

        Assert.Null(await subscription.Done.WaitAsync(Cancel));
        Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(request))).ErrorCode);
    }

    // Section "PUBLISH_DONE". A subscription's state can change before it, which only draft 22 tells about.
    [Fact]
    public async Task The_publisher_says_why_it_ends_a_subscription()
    {
        (_, Subscription subscription, ITransportStream request) = await SubscribeAsync();

        await SendAsync(request, "220003" + "011000" + "0b0006" + "0205" + "03656e64", endStream: true);

        Assert.Equal(new(StatusCode: 2, StreamCount: 5, "end"), await subscription.Done.WaitAsync(Cancel));
        Assert.Equal(0, await ReadAsync(request)); // This side ends its half too.
    }

    // Section "Redirect Structure": "If a server receives a Redirect with a non-zero Connect URI Length it MUST close the session".
    [Theory]
    [InlineData(false, "05000a" + "340000" + "0161" + "0101610162", false)]
    [InlineData(true, "05000a" + "340000" + "0161" + "0101610162", true)]
    [InlineData(true, "050009" + "340000" + "00" + "0101610162", false)] // To another track, on this session.
    public async Task Only_a_client_can_be_sent_to_another_uri(bool isServer, string answer, bool isViolation)
    {
        MoqtSession session = await StartAsync(isServer);
        Task<Subscription> subscribing = session.SubscribeAsync(s_track, new(), Cancel);

        await SendAsync(await _server.AcceptStreamAsync(Cancel), answer);

        Assert.Equal(isViolation, await Record.ExceptionAsync(() => subscribing) is MoqtException);
    }

    [Theory]
    [InlineData("", "0b0003" + "020500")] // No answer before the end.
    [InlineData("", "040001" + "07")] // An answer that stops too early.
    [InlineData(SubscribeOk, SubscribeOk)] // A second answer.
    [InlineData(SubscribeOk, "0b0001" + "02")]
    public async Task Breaking_a_rule_closes_the_session(string before, string bytes)
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.SubscribeAsync(s_track, new(), Cancel);

        await SendAsync(await AcceptRequestAsync(Subscribe), before + bytes);

        Assert.Equal(SessionError.ProtocolViolation, Assert.IsType<MoqtException>(await session.Closed.WaitAsync(Cancel)).Error);
        Assert.Equal(before == "", await Record.ExceptionAsync(() => subscribing) is MoqtException);
    }

    private static async Task SendAsync(ITransportStream stream, string bytes, bool endStream = false) =>
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream);

    private static async Task StopReadingAsync(ITransportStream stream)
    {
        stream.StopReading(0x1);
        await Assert.ThrowsAsync<QuicException>(() => ReadAsync(stream)); // By then the other side knows.
    }

    private static async Task<int> ReadAsync(ITransportStream stream) => await stream.ReadAsync(new byte[1]);

    private async Task<MoqtSession> StartAsync(bool isServer = false)
    {
        Task<MoqtSession> starting = MoqtSession.StartAsync(_client, isServer, new(), Cancel);
        await _server.AcceptStreamAsync(Cancel);
        await SendAsync(await _server.OpenStreamAsync(bidirectional: false, priority: 0, Cancel), Setup);
        return await starting;
    }

    private async Task<(MoqtSession Session, Subscription Subscription, ITransportStream Request)> SubscribeAsync()
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.SubscribeAsync(s_track, new(), Cancel);
        ITransportStream request = await AcceptRequestAsync(Subscribe);
        await SendAsync(request, SubscribeOk);
        return (session, await subscribing, request);
    }

    private async Task<ITransportStream> AcceptRequestAsync(string expected)
    {
        ITransportStream request = await _server.AcceptStreamAsync(Cancel);
        byte[] bytes = new byte[expected.Length / 2];
        Assert.Equal(bytes.Length, await request.ReadAsync(bytes));
        Assert.Equal(expected, Convert.ToHexStringLower(bytes));
        return request;
    }
}
