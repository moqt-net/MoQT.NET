using System.Collections.Concurrent;
using Microsoft.AspNetCore.Cors.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MoQT.NET.AspNetCore;

/// <summary>Gives each client to a handler, for as long as the application runs.</summary>
/// <remarks>
/// When it stops, the sessions stay open for a while, because the container disposes of the application's tracks only after that.
/// It does so before it disposes of this, if they were made later. Then what was written last still arrives, and so does the end of the tracks.
/// </remarks>
internal sealed partial class MoqtServer(
    IServiceProvider services,
    Func<IServiceProvider, MoqtListener> listen,
    Func<IServiceProvider, MoqtHandler> getHandler,
    IOptions<HostOptions> options,
    ILogger<MoqtServer> logger) : BackgroundService, IAsyncDisposable
{
    private readonly ConcurrentDictionary<MoqtSession, TaskCompletionSource> _open = new(); // Each one completes when its handler is done.
    private readonly TimeProvider _time = services.GetService<TimeProvider>() ?? TimeProvider.System;
    private MoqtListener? _listener;
    private long _lastRefusal;

    /// <summary>Starts to listen. If that fails, so does the start of the application.</summary>
    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        _listener = listen(services);
        _listener.IsOriginAllowed ??= IsAllowedByPolicy;
        _listener.ClientFailed += (_, error) => Log(error);
        LogListening(_listener.Port);
        await base.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Waits for the handlers, for as long as the application lets it.</summary>
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _ = CloseSessionsAsync(after: options.Value.ShutdownTimeout); // Also those whose handler doesn't stop.
        await base.StopAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Also runs if the application stopped while it was starting. It doesn't wait for handlers any more.</summary>
    public async ValueTask DisposeAsync()
    {
        Dispose(); // Which cancels what still runs.
        if (_listener is not null)
        {
            await _listener.DisposeAsync().ConfigureAwait(false);
        }

        await CloseSessionsAsync(after: TimeSpan.Zero).ConfigureAwait(false);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            await foreach (MoqtSession session in _listener!.WithCancellation(stoppingToken).ConfigureAwait(false))
            {
                _open[session] = new();
                _ = LogEndAsync(session);
                _ = Task.Run(() => ServeAsync(session, stoppingToken), CancellationToken.None); // So that a handler that blocks doesn't hold up the others.
            }
        }
        catch (OperationCanceledException)
        {
            // The application stops.
        }

        await _listener!.DisposeAsync().ConfigureAwait(false);
        await Task.WhenAll(_open.Values.Select(served => served.Task)).ConfigureAwait(false);
    }

    /// <summary>Asks the application's default CORS policy, as ASP.NET Core does itself for a request to another website.</summary>
    private bool IsAllowedByPolicy(string origin)
    {
        CorsOptions cors = services.GetRequiredService<IOptions<CorsOptions>>().Value;
        return cors.GetPolicy(cors.DefaultPolicyName) is { } policy && (policy.AllowAnyOrigin || policy.IsOriginAllowed(origin));
    }

    /// <summary>A page that is refused can be a mistake in the settings, so it's a warning. But anyone can cause it, so there's only one each minute.</summary>
    private void Log(MoqtException error)
    {
        long last = Volatile.Read(ref _lastRefusal);
        long now = _time.GetTimestamp();
        if (error is OriginRefusedException
            && (last == 0 || _time.GetElapsedTime(last, now) >= TimeSpan.FromMinutes(1))
            && Interlocked.CompareExchange(ref _lastRefusal, now, last) == last)
        {
            LogOriginRefused(error.Message);
        }
        else
        {
            LogClientFailed(error);
        }
    }

    /// <summary>Leaves out the reason's text, because the other side can write anything into that.</summary>
    private async Task LogEndAsync(MoqtSession session)
    {
        long start = _time.GetTimestamp();
        MoqtException reason = await session.Closed.ConfigureAwait(false);
        if (!logger.IsEnabled(LogLevel.Debug))
        {
            return;
        }

        string code = reason.ErrorCode is { } number ? $"the code 0x{number:x}" : "no code";
        MoqtStatistics statistics = session.GetStatistics();
        LogSessionEnded(
            _time.GetElapsedTime(start), code, statistics.RoundTripTime, statistics.BytesSent, statistics.BytesReceived, statistics.PacketsLost, statistics.PacketsSent);
    }

    private async Task ServeAsync(MoqtSession session, CancellationToken stopping)
    {
        try
        {
            await using AsyncServiceScope scope = services.CreateAsyncScope();
            await getHandler(scope.ServiceProvider).ServeAsync(session, stopping).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            // Which is how a handler usually stops.
        }
        catch (MoqtException e) when (session.Closed.IsCompleted)
        {
            LogClientLeft(e);
        }
        catch (Exception e)
        {
            LogHandlerFailed(e);
        }

        _open[session].SetResult();
        if (!stopping.IsCancellationRequested)
        {
            await session.DisposeAsync().ConfigureAwait(false);
            _open.TryRemove(session, out _);
        }
    }

    private async Task CloseSessionsAsync(TimeSpan after)
    {
        await Task.Delay(after).ConfigureAwait(false);
        await Task.WhenAll(_open.Keys.Select(session => session.DisposeAsync().AsTask())).ConfigureAwait(false);
    }

    [LoggerMessage(LogLevel.Information, "Listening for MoQT on UDP port {Port}.")]
    private partial void LogListening(int port);

    [LoggerMessage(LogLevel.Warning, "{Reason} It can be added to MoqtOptions.AllowedOrigins, or to the default CORS policy if those aren't set.")]
    private partial void LogOriginRefused(string reason);

    [LoggerMessage(LogLevel.Debug, "A client connected but didn't start a session.")]
    private partial void LogClientFailed(Exception error);

    [LoggerMessage(
        LogLevel.Debug,
        "A session ended after {Duration} with {Code}. Round trip {RoundTripTime}, {BytesSent} bytes sent, {BytesReceived} received, {PacketsLost} of {PacketsSent} packets lost.")]
    private partial void LogSessionEnded(TimeSpan duration, string code, TimeSpan roundTripTime, long bytesSent, long bytesReceived, long packetsLost, long packetsSent);

    [LoggerMessage(LogLevel.Debug, "A client left while its handler was using the session.")]
    private partial void LogClientLeft(Exception error);

    [LoggerMessage(LogLevel.Error, "A handler failed, so its session was closed.")]
    private partial void LogHandlerFailed(Exception error);
}
