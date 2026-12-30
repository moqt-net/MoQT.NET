using MoQT.NET;

namespace Chat;

/// <summary>Offers the chat to a relay, and again when the connection is lost.</summary>
internal sealed partial class RelayPublisher(Uri relay, MoqtOptions options, PublishedTrack chat, ILogger<RelayPublisher> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (true)
        {
            try
            {
                await using MoqtSession session = await MoqtSession.ConnectAsync(relay, options, stoppingToken);
                await session.PublishAsync(chat, stoppingToken);
                LogPublished(chat.Name, relay, session.Draft);
                LogLost(await session.Closed.WaitAsync(stoppingToken));
            }
            catch (MoqtException e)
            {
                LogLost(e);
            }

            await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
        }
    }

    [LoggerMessage(LogLevel.Information, "The chat is at {Relay} as {Track}, over {Draft}.")]
    private partial void LogPublished(TrackName track, Uri relay, MoqtDraft draft);

    [LoggerMessage(LogLevel.Warning, "The relay doesn't have the chat now.")]
    private partial void LogLost(Exception error);
}
