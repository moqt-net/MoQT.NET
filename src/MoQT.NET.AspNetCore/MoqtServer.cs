using System.Collections.Concurrent;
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
    private MoqtListener? _listener;

    /// <summary>Starts to listen. If that fails, so does the start of the application.</summary>
    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        _listener = listen(services);
        _listener.ClientFailed += (_, error) => LogClientFailed(error);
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

    [LoggerMessage(LogLevel.Debug, "A client connected but didn't start a session.")]
    private partial void LogClientFailed(Exception error);

    [LoggerMessage(LogLevel.Debug, "A client left while its handler was using the session.")]
    private partial void LogClientLeft(Exception error);

    [LoggerMessage(LogLevel.Error, "A handler failed, so its session was closed.")]
    private partial void LogHandlerFailed(Exception error);
}
