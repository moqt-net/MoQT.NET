using System.Diagnostics;
using System.Net;
using Microsoft.Extensions.Logging;

namespace MoQT.NET.Relay;

/// <summary>
/// Passes on tracks between sessions: what one publishes, any number of others can subscribe to. It doesn't change or read what is in them.
/// </summary>
/// <remarks>
/// Sessions come from a <see cref="MoqtListener"/> with <see cref="MoqtOptions.IsForRelay"/>, and publishers have to offer their tracks
/// with <see cref="MoqtSession.PublishAsync(PublishedTrack, CancellationToken)"/>. A subscriber starts with the next object.
/// Whoever looks for namespaces finds those that were announced with <see cref="MoqtSession.AnnounceAsync"/>, as far as it can subscribe to tracks in them.
/// So far, a relay doesn't have all the messages that the drafts want from one: it knows nothing of FETCH, TRACK_STATUS or SUBSCRIBE_TRACKS, and it doesn't
/// ask the publisher of a namespace for its tracks.
/// </remarks>
/// <param name="rules">Decides who gets in.</param>
/// <param name="logger">Hears what happens at the relay.</param>
/// <param name="options">How it works, if the defaults don't fit.</param>
public sealed partial class MoqtRelay(RelayRules rules, ILogger<MoqtRelay> logger, RelayOptions? options = null)
{
    private readonly RelayRules _rules = rules ?? throw new ArgumentNullException(nameof(rules));
    private readonly ILogger _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    private readonly RelayOptions _options = options ?? new();
    private readonly Dictionary<string, RelayScope> _scopes = []; // Those with sessions.
    private long _lastSession;

    /// <summary>How many scopes have sessions. The others take no memory.</summary>
    internal int ScopeCount
    {
        get
        {
            lock (_scopes)
            {
                return _scopes.Count;
            }
        }
    }

    /// <summary>Serves a client until it leaves, and closes its session.</summary>
    /// <param name="session">The client's session. Nothing else can read its requests and offers.</param>
    /// <param name="cancellationToken">Closes the session at once.</param>
    /// <exception cref="InvalidOperationException">The session was accepted without <see cref="MoqtOptions.IsForRelay"/>.</exception>
    public async Task ServeAsync(MoqtSession session, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(session);
        if (!session.IsForRelay)
        {
            throw new InvalidOperationException($"A relay needs sessions that were accepted with {nameof(MoqtOptions)}.{nameof(MoqtOptions.IsForRelay)}.");
        }

        long start = Stopwatch.GetTimestamp();
        var visit = new Visit(session, Interlocked.Increment(ref _lastSession));
        RelayScope? scope = null;
        if (_options.LogAddresses)
        {
            LogAddress(visit.Id, session.RemoteAddress);
        }

        try
        {
            await using (session.ConfigureAwait(false))
            {
                if (await AdmitAsync(visit, cancellationToken).ConfigureAwait(false) is not { } pass)
                {
                    await session.EndAsync(new SessionException(SessionError.Unauthorized, "The relay's rules don't allow this session.")).ConfigureAwait(false);
                    return;
                }

                scope = Enter(pass.Scope);
                await Task.WhenAll(
                    HandleAsync(session.ReadOffersAsync(cancellationToken), offer => TakeOfferAsync(visit, pass, scope, offer)),
                    HandleAsync(session.ReadRequestsAsync(cancellationToken), request => AnswerAsync(visit, pass, scope, request)),
                    HandleAsync(session.ReadAnnouncementsAsync(cancellationToken), request => TakeAnnouncementAsync(visit, pass, scope, request)),
                    HandleAsync(session.ReadSearchesAsync(cancellationToken), request => AnswerAsync(visit, pass, scope, request))).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Its session is closed by now.
        }
        finally
        {
            MoqtStatistics statistics = session.GetStatistics();
            LogEnded(visit.Id, Stopwatch.GetElapsedTime(start), statistics.BytesReceived, statistics.BytesSent, statistics.PacketsLost, statistics.PacketsSent);
            await visit.EndAsync().ConfigureAwait(false); // What its tracks still have goes to their subscribers.
            Leave(scope);
        }

        // None of them waits for another one.
        async Task HandleAsync<T>(IAsyncEnumerable<T> requests, Func<T, Task> handle)
        {
            await foreach (T request in requests.ConfigureAwait(false))
            {
                visit.Start(() => handle(request));
            }
        }
    }

    private RelayScope Enter(string name)
    {
        lock (_scopes)
        {
            if (!_scopes.TryGetValue(name, out RelayScope? scope))
            {
                _scopes[name] = scope = new(name);
            }

            scope.Sessions++;
            return scope;
        }
    }

    private void Leave(RelayScope? scope)
    {
        lock (_scopes)
        {
            if (scope is not null && --scope.Sessions == 0)
            {
                _scopes.Remove(scope.Name);
            }
        }
    }

    private async Task<RelayPass?> AdmitAsync(Visit visit, CancellationToken cancellationToken)
    {
        try
        {
            RelayPass? pass = await _rules.AdmitAsync(new(visit.Session.RequestedAddress, visit.Session.Origin), cancellationToken).ConfigureAwait(false);
            if (pass is null)
            {
                LogRefused(visit.Id);
            }
            else
            {
                LogAdmitted(visit.Id, Show(pass.Label), Show(pass.Scope), visit.Session.Draft);
            }

            return pass;
        }
        catch (Exception e) when (!cancellationToken.IsCancellationRequested)
        {
            LogRulesFailed(e, visit.Id); // Without an answer, nobody gets in.
            return null;
        }
    }

    private async Task TakeOfferAsync(Visit visit, RelayPass pass, RelayScope scope, PublishRequest offer)
    {
        if (!pass.CanPublish(offer.Track))
        {
            LogForbidden(visit.Id, "publish", Show(offer.Track));
            await offer.RejectAsync(RequestError.Unauthorized).ConfigureAwait(false);
            return;
        }

        var track = new PublishedTrack(offer.Track, offer.Message.Properties, offer.Message.Parameters.LargestObject) { MaxSubscriberBuffer = _options.MaxSubscriberBuffer };
        var accepted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var relayed = new RelayedTrack(track, accepted.Task);
        if (!scope.Tracks.TryAdd(offer.Track, relayed))
        {
            LogTaken(visit.Id, Show(offer.Track));
            await offer.RejectAsync(RequestError.Uninterested, "Another session publishes this track.").ConfigureAwait(false);
            return;
        }

        SubscribedTrack taken = await offer.AcceptAsync().ConfigureAwait(false);
        accepted.SetResult();
        LogTrackStarted(visit.Id, Show(offer.Track));
        PublishDoneStatus status = await new TrackForwarder(taken.Subscription, track).RunAsync().ConfigureAwait(false);
        scope.Tracks.TryRemove(new(offer.Track, relayed)); // From here on, someone else can publish it.
        LogTrackEnded(visit.Id, Show(offer.Track), status);
        await track.EndAsync(status, status switch
        {
            PublishDoneStatus.TrackEnded => "",
            PublishDoneStatus.MalformedTrack => "The publisher broke a rule.",
            _ => "The publisher has left.",
        }).ConfigureAwait(false);
    }

    private async Task TakeAnnouncementAsync(Visit visit, RelayPass pass, RelayScope scope, AnnounceRequest request)
    {
        if (!pass.CanPublish(request.Namespace))
        {
            LogForbidden(visit.Id, "announce", Show(request.Namespace));
            await request.RejectAsync(RequestError.Unauthorized).ConfigureAwait(false);
            return;
        }

        scope.Announce(request.Namespace); // First, so that it can be found as soon as its publisher has the answer.
        LogAnnounced(visit.Id, Show(request.Namespace));
        await request.AcceptAsync().ConfigureAwait(false);
        await request.Ended.ConfigureAwait(false);
        scope.Withdraw(request.Namespace);
        LogWithdrawn(visit.Id, Show(request.Namespace));
    }

    private async Task AnswerAsync(Visit visit, RelayPass pass, RelayScope scope, SearchRequest request)
    {
        if (pass.CanSee(request.Prefix))
        {
            LogSearching(visit.Id, Show(request.Prefix));
            request.Accept(scope.Namespaces, pass.CanSee);
        }
        else
        {
            LogForbidden(visit.Id, "look for namespaces in", Show(request.Prefix));
            await request.RejectAsync(RequestError.Unauthorized).ConfigureAwait(false);
        }
    }

    private async Task AnswerAsync(Visit visit, RelayPass pass, RelayScope scope, SubscribeRequest request)
    {
        if (!pass.CanSubscribe(request.Track))
        {
            LogForbidden(visit.Id, "subscribe to", Show(request.Track));
            await request.RejectAsync(RequestError.Unauthorized).ConfigureAwait(false);
        }
        else if (!scope.Tracks.TryGetValue(request.Track, out RelayedTrack? track) || !await TrySubscribeAsync(visit, request, track).ConfigureAwait(false))
        {
            LogMissing(visit.Id, Show(request.Track));
            await request.RejectAsync(RequestError.DoesNotExist).ConfigureAwait(false);
        }
    }

    /// <summary>Returns false if the track has just ended.</summary>
    private async Task<bool> TrySubscribeAsync(Visit visit, SubscribeRequest request, RelayedTrack relayed)
    {
        await relayed.Accepted.ConfigureAwait(false); // Section "Subscriber Interactions": this has to come before SUBSCRIBE_OK.
        PublishedTrack track = relayed.Track;
        Publication? publication = null;
        try
        {
            await track.AddSubscriberAsync(
                async (largest, properties, _) => publication = await request.AcceptAsync(new() { LargestObject = largest }, properties).ConfigureAwait(false)).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return false;
        }

        LogSubscribed(visit.Id, Show(track.Name));
        publication!.Over.Register(() =>
        {
            if (publication.Status == PublishDoneStatus.TooFarBehind)
            {
                LogTooFarBehind(visit.Id, Show(track.Name));
            }
            else
            {
                LogUnsubscribed(visit.Id, Show(track.Name));
            }
        });
        return true;
    }

    private object Show(object? name) => _options.LogNames ? name ?? "(no name)" : "(hidden)";

    [LoggerMessage(LogLevel.Information, "Session {Session} comes from {Address}.")]
    private partial void LogAddress(long session, IPAddress? address);

    [LoggerMessage(LogLevel.Information, "Session {Session} was let in as {Label}, to {Scope}, over {Draft}.")]
    private partial void LogAdmitted(long session, object label, object scope, MoqtDraft draft);

    [LoggerMessage(LogLevel.Information, "Session {Session} was refused.")]
    private partial void LogRefused(long session);

    [LoggerMessage(LogLevel.Error, "The rules failed, so session {Session} was refused.")]
    private partial void LogRulesFailed(Exception error, long session);

    [LoggerMessage(LogLevel.Information, "Session {Session} ended after {Duration}. It sent {Received} bytes and was sent {Sent}, with {Lost} of {Packets} packets lost.")]
    private partial void LogEnded(long session, TimeSpan duration, long received, long sent, long lost, long packets);

    [LoggerMessage(LogLevel.Information, "Session {Session} publishes {Track}.")]
    private partial void LogTrackStarted(long session, object track);

    [LoggerMessage(LogLevel.Information, "Session {Session} doesn't publish {Track} any more: {Status}.")]
    private partial void LogTrackEnded(long session, object track, PublishDoneStatus status);

    [LoggerMessage(LogLevel.Warning, "Session {Session} was too slow for {Track}, so its subscription was ended.")]
    private partial void LogTooFarBehind(long session, object track);

    [LoggerMessage(LogLevel.Debug, "Session {Session} subscribed to {Track}.")]
    private partial void LogSubscribed(long session, object track);

    [LoggerMessage(LogLevel.Debug, "Session {Session} doesn't get {Track} any more.")]
    private partial void LogUnsubscribed(long session, object track);

    [LoggerMessage(LogLevel.Debug, "Session {Session} announced {Namespace}.")]
    private partial void LogAnnounced(long session, object @namespace);

    [LoggerMessage(LogLevel.Debug, "Session {Session} doesn't announce {Namespace} any more.")]
    private partial void LogWithdrawn(long session, object @namespace);

    [LoggerMessage(LogLevel.Debug, "Session {Session} looks for namespaces in {Namespace}.")]
    private partial void LogSearching(long session, object @namespace);

    [LoggerMessage(LogLevel.Debug, "Session {Session} isn't allowed to {Action} {Track}.")]
    private partial void LogForbidden(long session, string action, object track);

    [LoggerMessage(LogLevel.Debug, "Session {Session} asked for {Track}, which nobody publishes.")]
    private partial void LogMissing(long session, object track);

    [LoggerMessage(LogLevel.Debug, "Session {Session} offered {Track}, which another session publishes.")]
    private partial void LogTaken(long session, object track);
}
