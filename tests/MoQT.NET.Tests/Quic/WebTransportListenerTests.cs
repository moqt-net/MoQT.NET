using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;
using MoQT.NET.Tests.WebTransport;
using MoQT.NET.WebTransport;

namespace MoQT.NET.Tests.Quic;

public sealed class WebTransportListenerTests : IDisposable
{
    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();

    public WebTransportListenerTests() => File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    public void Dispose()
    {
        _certificate.Dispose();
        File.Delete(_trustedFile);
    }

    // The first stream is for a request that finds nothing, so the session has another ID than 0.
    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    public async Task A_page_can_follow_a_track(int number)
    {
        MoqtDraft draft = number == 18 ? MoqtDraft.Draft18 : MoqtDraft.Draft22;
        await using var listener = new MoqtListener(port: 0, _certificate, new() { AllowedOrigins = [TestPage.Origin] });
        TestPage page = await TestPage.ConnectAsync(listener, _trustedFile);
        Assert.Equal("404", await WebTransportPair.AskAsync(page.Quic, page.Session, draft, id: 0, (":method", "GET"), (":scheme", "https"), (":authority", "localhost"), (":path", "/")));

        Assert.Equal("200", await page.AskAsync(draft, id: 4));

        Task<MoqtSession> connecting = MoqtSession.StartAsync(page.Session, isServer: false, new(), Cancel);
        await using MoqtSession server = await listener.FirstAsync(Cancel);
        await using MoqtSession client = await connecting;
        Assert.Equal(draft, server.Draft);

        Task<SubscribedTrack> subscribing = client.SubscribeAsync(new(["a"], "b"), cancellationToken: Cancel);
        await using var published = new PublishedTrack(new(["a"], "b"));
        SubscribeRequest request = await server.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        await request.AcceptAsync(published);
        SubscribedTrack track = await subscribing;
        byte[] payload = [.. Enumerable.Range(0, 100_000).Select(i => (byte)i)];
        await using (GroupWriter group = published.StartGroup())
        {
            await group.WriteAsync(payload, Cancel);
        }

        MoqtObject received = await track.FirstAsync(Cancel);
        Assert.Equal(payload, received.Payload.ToArray());
        Assert.InRange(server.GetStatistics().BytesSent, payload.Length, long.MaxValue);

        await client.CloseAsync();
        Assert.Equal((ulong)SessionError.NoError, Assert.IsType<QuicException>(await server.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    [Fact]
    public async Task A_page_that_isnt_allowed_doesnt_disturb_the_others()
    {
        await using var listener = new MoqtListener(port: 0, _certificate);
        var failed = new TaskCompletionSource<MoqtException>();
        listener.ClientFailed += (_, e) => failed.TrySetResult(e);

        TestPage page = await TestPage.ConnectAsync(listener, _trustedFile);
        Assert.Equal("403", await page.AskAsync(MoqtDraft.Draft22));

        Assert.Equal(TestPage.Origin, Assert.IsType<OriginRefusedException>(await failed.Task.WaitAsync(Cancel)).Origin);
        Assert.Equal((ulong)HttpError.NoError, (await page.Quic.Closed.WaitAsync(Cancel)).ErrorCode);
        listener.IsOriginAllowed = origin => origin == TestPage.Origin;
        page = await TestPage.ConnectAsync(listener, _trustedFile);
        Assert.Equal("200", await page.AskAsync(MoqtDraft.Draft22));
        await page.Session.CloseAsync(errorCode: 0);
    }

    [Fact]
    public async Task Pages_that_nobody_has_taken_hear_that_the_listener_is_over()
    {
        await using var listener = new MoqtListener(port: 0, _certificate, new() { AllowedOrigins = [TestPage.Origin] });
        TestPage waiting = await TestPage.ConnectAsync(listener, _trustedFile);
        Assert.Equal("200", await waiting.AskAsync(MoqtDraft.Draft22));
        await using MoqtSession session = await MoqtSession.StartAsync(waiting.Session, isServer: false, new(), Cancel);
        TestPage silent = await TestPage.ConnectAsync(listener, _trustedFile);
        Assert.Equal("200", await silent.AskAsync(MoqtDraft.Draft22));
        await silent.Session.AcceptStreamAsync(Cancel); // The listener's setup message. It gets no answer.
        TestPage starting = await TestPage.ConnectAsync(listener, _trustedFile);
        await starting.Session.PeerSettings.WaitAsync(Cancel); // From here on, the listener knows that it's a page.

        await listener.DisposeAsync();

        Assert.Equal((ulong)SessionError.NoError, (await waiting.Session.Closed.WaitAsync(Cancel)).ErrorCode);
        Assert.Equal((ulong)SessionError.NoError, (await silent.Session.Closed.WaitAsync(Cancel)).ErrorCode);
        Assert.Equal((ulong)HttpError.NoError, (await starting.Quic.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    [Theory]
    [InlineData(null, null, false)]
    [InlineData(null, true, true)]
    [InlineData(null, false, false)]
    [InlineData("", true, false)]
    [InlineData("https://example.com", false, true)]
    [InlineData("https://example.com:8080", true, false)]
    [InlineData("http://example.com", null, false)]
    [InlineData("https://example.org|https://example.com", null, true)]
    public async Task The_list_of_websites_comes_before_the_function(string? list, bool? function, bool expected)
    {
        await using var listener = new MoqtListener(port: 0, _certificate, new() { AllowedOrigins = list?.Split('|', StringSplitOptions.RemoveEmptyEntries) });
        if (function is { } allows)
        {
            listener.IsOriginAllowed = _ => allows;
        }

        Assert.Equal(expected, listener.Allows(TestPage.Origin));
    }

    [Fact]
    public async Task A_function_that_fails_only_refuses_the_page()
    {
        await using var listener = new MoqtListener(port: 0, _certificate) { IsOriginAllowed = _ => throw new FormatException() };
        var failed = new TaskCompletionSource<MoqtException>();
        listener.ClientFailed += (_, e) => failed.TrySetResult(e);

        TestPage page = await TestPage.ConnectAsync(listener, _trustedFile);
        await Assert.ThrowsAnyAsync<MoqtException>(() => page.AskAsync(MoqtDraft.Draft22));

        Assert.IsType<FormatException>((await failed.Task.WaitAsync(Cancel)).InnerException);
        await using MoqtSession other = await MoqtSession.ConnectAsync(new($"moqt://localhost:{listener.Port}"), new() { TrustedCertificateFile = _trustedFile }, Cancel);
    }
}
