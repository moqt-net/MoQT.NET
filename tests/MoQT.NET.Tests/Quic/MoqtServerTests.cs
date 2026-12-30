using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using MoQT.NET.AspNetCore;

namespace MoQT.NET.Tests.Quic;

public sealed class MoqtServerTests : IAsyncDisposable
{
    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();
    private readonly WebApplicationBuilder _builder = WebApplication.CreateSlimBuilder(["--urls", "http://127.0.0.1:0"]);
    private readonly Calls _calls = new();
    private MoqtListener? _listener;
    private WebApplication? _app;

    public MoqtServerTests()
    {
        File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());
        _builder.Services.AddMoqtServer<TestHandler>(_ => _listener = new(port: 0, _certificate));
        _builder.Services.AddSingleton(_ => new PublishedTrack(new(["a"], "b"))).AddSingleton(_calls);
    }

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    public async ValueTask DisposeAsync()
    {
        await (_app?.DisposeAsync() ?? default);
        _certificate.Dispose();
        File.Delete(_trustedFile);
    }

    [Fact]
    public async Task Each_client_gets_a_handler_with_services()
    {
        var handlers = new List<TestHandler>();
        await StartAsync(async (handler, session, stopping) =>
        {
            lock (handlers)
            {
                handlers.Add(handler);
            }

            await AcceptAsync(handler, session, stopping);
        });

        await using MoqtSession first = await ConnectAsync();
        await using MoqtSession second = await ConnectAsync();
        SubscribedTrack[] tracks = [await first.SubscribeAsync(new(["a"], "b"), cancellationToken: Cancel), await second.SubscribeAsync(new(["a"], "b"), cancellationToken: Cancel)];
        await handlers[0].Track.StartGroup().WriteAsync(new byte[] { 1 }, Cancel);

        foreach (SubscribedTrack track in tracks)
        {
            Assert.Equal(1, (await track.FirstAsync(Cancel)).Payload.Span[0]);
        }

        Assert.NotSame(handlers[0], handlers[1]);
        await first.DisposeAsync();
        await Wait.UntilAsync(() => _calls.Disposed == 1); // With everything else in its scope.
    }

    [Fact]
    public async Task A_handler_that_fails_or_blocks_only_affects_its_own_client()
    {
        using var blocking = new ManualResetEventSlim();
        await StartAsync((_, _, stopping) =>
        {
            switch (_calls.Made)
            {
                case 2:
                    throw new InvalidOperationException("A fault in the application.");
                case 3:
                    blocking.Wait(Cancel);
                    return Task.CompletedTask;
                default:
                    return Task.Delay(Timeout.Infinite, stopping);
            }
        });

        _calls.FailsToMake = true;
        await ConnectInVainAsync();
        _calls.FailsToMake = false;
        await ConnectInVainAsync();
        await using MoqtSession blocked = await ConnectAsync();
        await Wait.UntilAsync(() => _calls.Made == 3);
        await using MoqtSession served = await ConnectAsync();
        await Wait.UntilAsync(() => _calls.Made == 4);

        blocking.Set();
        await blocked.Closed.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        Assert.Equal(2, _calls.Disposed);
        Assert.False(served.Closed.IsCompleted);
    }

    // Section "PUBLISH_DONE": without one, a subscriber's loop fails when the connection closes.
    [Fact]
    public async Task What_was_written_last_still_arrives_when_the_application_stops()
    {
        PublishedTrack? published = null;
        await StartAsync(async (handler, session, stopping) =>
        {
            published = handler.Track;
            await AcceptAsync(handler, session, stopping);
        });
        await using MoqtSession client = await ConnectAsync();
        SubscribedTrack track = await client.SubscribeAsync(new(["a"], "b"), cancellationToken: Cancel);
        for (int i = 0; i < 10; i++)
        {
            await using GroupWriter group = published!.StartGroup();
            await group.WriteAsync(new byte[100_000], Cancel);
        }

        Task stopping = StopAsync();

        Assert.Equal(10, await track.CountAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(5), Cancel));
        await stopping.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        await client.Closed.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
    }

    [Fact]
    public async Task A_handler_that_ignores_the_end_doesnt_keep_the_application_from_stopping()
    {
        _builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromSeconds(1));
        await StartAsync((_, _, _) => Task.Delay(Timeout.Infinite, Cancel));
        await using MoqtSession client = await ConnectAsync();
        await Wait.UntilAsync(() => _calls.Made == 1);

        await _app!.StopAsync(Cancel).WaitAsync(TimeSpan.FromSeconds(10), Cancel);

        await client.Closed.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        await Assert.ThrowsAnyAsync<MoqtException>(ConnectAsync);
    }

    [Fact]
    public async Task An_application_that_fails_to_start_gives_the_port_back()
    {
        await using var other = new MoqtListener(port: 0, _certificate);
        _builder.Services.AddMoqtServer<TestHandler>(other.Port, _certificate); // A second server, whose port is taken.
        _app = _builder.Build();

        await Assert.ThrowsAnyAsync<MoqtException>(() => _app.StartAsync(Cancel));
        await _app.DisposeAsync();

        await new MoqtListener(_listener!.Port, _certificate).DisposeAsync();
    }

    [Theory]
    [InlineData(null, "", false)]
    [InlineData(null, TestPage.Origin, true)]
    [InlineData(null, "https://*.com", true)]
    [InlineData(null, "*", true)]
    [InlineData(null, "https://example.org", false)]
    [InlineData("", TestPage.Origin, false)]
    [InlineData(TestPage.Origin, "https://example.org", true)]
    public async Task The_default_cors_policy_counts_if_no_websites_are_set(string? list, string policy, bool expected)
    {
        _builder.Services.AddMoqtServer<TestHandler>(_ => _listener = new(
            port: 0, _certificate, new() { AllowedOrigins = list?.Split('|', StringSplitOptions.RemoveEmptyEntries) }));
        _builder.Services.AddCors(cors => cors.AddPolicy("other", other => other.AllowAnyOrigin()));
        if (policy.Length > 0)
        {
            _builder.Services.AddCors(cors => cors.AddDefaultPolicy(origins => origins.WithOrigins(policy).SetIsOriginAllowedToAllowWildcardSubdomains()));
        }

        await StartAsync(AcceptAsync);

        Assert.Equal(expected, _listener!.Allows(TestPage.Origin));
    }

    [Fact]
    public async Task Without_cors_no_page_can_connect_unless_the_application_decides_itself()
    {
        await StartAsync(AcceptAsync);
        Assert.False(_listener!.Allows(TestPage.Origin));

        await StopAsync();
        WebApplicationBuilder builder = WebApplication.CreateSlimBuilder(["--urls", "http://127.0.0.1:0"]);
        MoqtListener? own = null;
        builder.Services.AddMoqtServer<TestHandler>(_ => own = new(port: 0, _certificate) { IsOriginAllowed = _ => true });
        await using WebApplication app = builder.Build();
        await app.StartAsync(Cancel);
        Assert.True(own!.Allows(TestPage.Origin));
    }

    [Fact]
    public async Task Refused_pages_give_one_warning_each_minute()
    {
        var log = new TestLog(TestPage.Origin);
        var time = new FakeTimeProvider();
        _builder.Logging.AddProvider(log).SetMinimumLevel(LogLevel.Debug);
        _builder.Services.AddSingleton<TimeProvider>(time);
        await StartAsync(AcceptAsync);

        Assert.Equal(LogLevel.Warning, await RefuseAsync());
        Assert.Equal(LogLevel.Debug, await RefuseAsync());
        time.Advance(TimeSpan.FromMinutes(1));
        Assert.Equal(LogLevel.Warning, await RefuseAsync());

        async Task<LogLevel> RefuseAsync()
        {
            TestPage page = await TestPage.ConnectAsync(_listener!, _trustedFile);
            Assert.Equal("403", await page.AskAsync(MoqtDraft.Draft22));
            return (await log.Lines.ReadAsync(Cancel)).Level;
        }
    }

    [Fact]
    public async Task A_session_leaves_a_line_in_the_log_when_it_ends()
    {
        var log = new TestLog("session ended");
        var time = new FakeTimeProvider();
        _builder.Logging.AddProvider(log).SetMinimumLevel(LogLevel.Debug);
        _builder.Services.AddSingleton<TimeProvider>(time);
        await StartAsync(AcceptAsync);
        MoqtSession client = await ConnectAsync();
        await Wait.UntilAsync(() => _calls.Made == 1);
        time.Advance(TimeSpan.FromSeconds(90));

        await client.DisposeAsync();

        (LogLevel level, string text) = await log.Lines.ReadAsync(Cancel);
        Assert.Equal(LogLevel.Debug, level);
        Assert.Matches(@"^A session ended after 00:01:30 with the code 0x0\. Round trip 00:00:00\.\d+, [1-9]\d* bytes sent, [1-9]\d* received, \d+ of [1-9]\d* packets lost\. $", text);
    }

    private static async Task AcceptAsync(TestHandler handler, MoqtSession session, CancellationToken stopping)
    {
        await foreach (SubscribeRequest request in session.ReadRequestsAsync(stopping))
        {
            await request.AcceptAsync(handler.Track);
        }
    }

    private async Task StartAsync(Func<TestHandler, MoqtSession, CancellationToken, Task> serve)
    {
        _calls.Serve = serve;
        _app = _builder.Build();
        await _app.StartAsync(Cancel);
    }

    /// <summary>Does what <c>app.Run()</c> does at the end.</summary>
    private async Task StopAsync()
    {
        await _app!.StopAsync(Cancel);
        await _app.DisposeAsync();
    }

    /// <summary>The server can already close the session before the client has it.</summary>
    private async Task ConnectInVainAsync()
    {
        try
        {
            await using MoqtSession session = await ConnectAsync();
            await session.Closed.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        }
        catch (MoqtException e)
        {
            Assert.Equal(0ul, e.ErrorCode);
        }
    }

    private Task<MoqtSession> ConnectAsync() =>
        MoqtSession.ConnectAsync(new Uri($"moqt://localhost:{_listener!.Port}"), new() { TrustedCertificateFile = _trustedFile }, Cancel);

    private sealed class Calls
    {
        public int Made;
        public int Disposed;

        public Func<TestHandler, MoqtSession, CancellationToken, Task>? Serve { get; set; }

        public bool FailsToMake { get; set; }
    }

    private sealed class TestHandler : MoqtHandler, IDisposable
    {
        private readonly Calls _calls;

        public TestHandler(Calls calls, PublishedTrack track)
        {
            (_calls, Track) = (calls, track);
            Interlocked.Increment(ref calls.Made);
            if (calls.FailsToMake)
            {
                throw new InvalidOperationException("Another fault in the application.");
            }
        }

        public PublishedTrack Track { get; }

        public void Dispose() => Interlocked.Increment(ref _calls.Disposed);

        public override Task ServeAsync(MoqtSession session, CancellationToken stopping) => _calls.Serve!(this, session, stopping);
    }
}
