using System.Diagnostics;
using System.Net;
using Microsoft.Extensions.Logging;

namespace MoQT.NET.Relay;

/// <summary>
/// Passes on tracks between sessions: what one publishes, any number of others can subscribe to. It doesn't change or read what is in them.
/// </summary>
/// <remarks>
/// Sessions come from a <see cref="MoqtListener"/> with <see cref="MoqtOptions.IsForRelay"/>. Publishers offer their tracks
/// with <see cref="MoqtSession.PublishAsync(PublishedTrack, CancellationToken)"/>, or announce a namespace with <see cref="MoqtSession.AnnounceAsync"/>.
/// Then the relay asks them for a track once someone wants it, and takes it only once for everyone. A subscriber starts with the next object, or with the current group if it wants that.
/// Whoever looks for namespaces finds those that were announced, as far as it can subscribe to tracks in them.
/// So far, a relay doesn't do all that the drafts want from one: it knows nothing of TRACK_STATUS or SUBSCRIBE_TRACKS, and with FETCH, a subscriber only gets the current group.
/// <para>
/// Several publishers can have the same track, up to <see cref="RelayOptions.MaxPublishersPerTrack"/>. Each object goes on once, whoever sends it first, and the
/// relay doesn't check whether the others have the same in it. The track goes on until the last one has left. Whoever can publish a name can add to its track,
/// and ends it for everyone by breaking a rule of the protocol. So give each publisher names of its own, unless they belong together.
/// </para>
/// <para>
/// If the last one loses its connection, the track waits for it, or for another one, for <see cref="RelayOptions.PublisherReturnTime"/>. A publisher that closes its
/// session isn't waited for. Until a connection times out, the relay can't know that it was lost: see <see cref="MoqtOptions.IdleTimeout"/>.
/// </para>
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

    /// <summary>
    /// Serves a client until it leaves, and closes its session. If its connection was lost, this goes on until its tracks and namespaces have another publisher, or for
    /// <see cref="RelayOptions.PublisherReturnTime"/> at most.
    /// </summary>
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
        var visit = new Visit(session, Interlocked.Increment(ref _lastSession), cancellationToken);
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

        var publisher = new TrackPublisher(visit.Id, isAskedFor: false);
        RelayedTrack relayed;
        while (!(relayed = scope.Tracks.GetOrAdd(offer.Track, name => new(name, _options))).TryClaim(publisher))
        {
            if (await relayed.Track.ConfigureAwait(false) is not null && relayed.TryJoin(publisher, offer.Message.Parameters.LargestObject))
            {
                break;
            }

            scope.Tracks.TryRemove(new(offer.Track, relayed)); // It's ending at this moment, so this needs a new one.
        }

        bool wantsMissed = relayed.Joiner is null ? _options.MaxNewestGroupSize > 0 : publisher.IsBack; // The others don't have to send what came before.
        Subscription taken = await offer.AcceptAsync(Delivery.Complete, wantsMissed).ConfigureAwait(false);
        await ForwardAsync(visit, publisher, scope, relayed, taken, offer.Message.Parameters.LargestObject, offer.Message.Properties).ConfigureAwait(false);
    }

    private PublishedTrack CreateTrack(TrackName name, Location? largest, byte[] properties) => new(name, properties, largest)
    {
        MaxSubscriberBuffer = _options.MaxSubscriberBuffer,
        SubscriberTimeout = _options.SubscriberTimeout,
        MinSubscriberBytes = _options.MinSubscriberBytes,
        MaxNewestGroupSize = _options.MaxNewestGroupSize,
        ReorderingTimeout = _options.ReorderingTimeout,
        Time = _options.Time,
    };

    private SubgroupJoiner CreateJoiner(PublishedTrack track, Subscription? first = null) =>
        new(track, _options.MaxRememberedRanges, first) { MaxSilence = _options.PublisherReturnTime };

    /// <summary>Passes on a track from one of its publishers, until that one ends it or the relay doesn't want it any more. The last one ends it for the subscribers.</summary>
    private async Task ForwardAsync(Visit visit, TrackPublisher publisher, RelayScope scope, RelayedTrack relayed, Subscription taken, Location? largest, byte[] properties)
    {
        if (relayed.ReplaceSilent() is { } silent)
        {
            LogReplaced(silent.Session, Show(relayed.Name), publisher.Session);
            silent.Stop();
        }

        using CancellationTokenRegistration stopping = publisher.Stopped.Register(taken.Cancel);
        LogTrackStarted(publisher.Session, Show(relayed.Name));
        if (relayed.Joiner is null)
        {
            PublishedTrack track = CreateTrack(relayed.Name, largest, properties);
            if (taken.Missed is not null)
            {
                track.ExpectMissed();
            }

            relayed.Start(CreateJoiner(track, taken), StopTaking);
        }

        Func<SubgroupJoiner> startOver = () => CreateJoiner(CreateTrack(relayed.Name, largest: null, properties));
        PublishDoneStatus status = await new TrackForwarder(taken, () => relayed.Joiner!, Hear, publisher).RunAsync().ConfigureAwait(false);
        bool isLost = taken.Error is { IsConnectionLost: true } && (await visit.Session.Closed.ConfigureAwait(false)).ErrorCode is null;
        PublishDoneStatus? reason = relayed.Remove(publisher, status, isLost);
        LogTrackEnded(publisher.Session, Show(relayed.Name), status);
        if (reason is not null && isLost && await WaitForReturnAsync(visit, relayed).ConfigureAwait(false))
        {
            return;
        }

        if (reason is not { } last)
        {
            _ = relayed.Joiner!.CutOffHeldLaterAsync(publisher: publisher); // Another one can still have to send them.
            return;
        }

        relayed.Joiner!.CutOffHeld();
        scope.Tracks.TryRemove(new(relayed.Name, relayed)); // From here on, it can be published again.
        await relayed.Joiner.Track.EndAsync(last, last switch
        {
            PublishDoneStatus.TrackEnded => "",
            PublishDoneStatus.MalformedTrack => "The publisher broke a rule.",
            _ => "The publisher has left.",
        }).ConfigureAwait(false);

        void Hear(Location location)
        {
            if (relayed.Hear(publisher, location, startOver) is { } before)
            {
                LogStartedOver(publisher.Session, Show(relayed.Name));
                before.Stop();
                visit.Start(() => before.Track.EndAsync(PublishDoneStatus.InternalError, "The publisher has started over."));
            }
        }

        void StopTaking(TrackPublisher one)
        {
            LogUnused(Show(relayed.Name), one.Session);
            one.Stop();
        }
    }

    /// <summary>Returns false if nobody publishes the track in time.</summary>
    private async Task<bool> WaitForReturnAsync(Visit visit, RelayedTrack relayed)
    {
        Task<bool> returned = relayed.WaitForPublisherAsync();
        var limit = Task.Delay(_options.PublisherReturnTime, _options.Time, visit.Stopping);
        LogLost(visit.Id, Show(relayed.Name), _options.PublisherReturnTime);
        if (await Task.WhenAny(returned, limit).ConfigureAwait(false) == limit)
        {
            relayed.StopWaiting();
        }

        return await returned.ConfigureAwait(false);
    }

    private async Task TakeAnnouncementAsync(Visit visit, RelayPass pass, RelayScope scope, AnnounceRequest request)
    {
        if (!pass.CanPublish(request.Namespace))
        {
            LogForbidden(visit.Id, "announce", Show(request.Namespace));
            await request.RejectAsync(RequestError.Unauthorized).ConfigureAwait(false);
            return;
        }

        RelayScope.Announced announced = scope.Announce(request.Namespace, visit); // First, so that it can be found as soon as its publisher has the answer.
        LogAnnounced(visit.Id, Show(request.Namespace));
        foreach (RelayedTrack relayed in scope.Tracks.Values.Where(one => one.Name.IsIn(request.Namespace)))
        {
            Ask(visit, scope, relayed); // Others send it or are asked for it already.
        }

        scope.Replace(request.Namespace);
        await request.AcceptAsync().ConfigureAwait(false);
        await request.Ended.ConfigureAwait(false);
        if (await request.IsLost.ConfigureAwait(false) && (await visit.Session.Closed.ConfigureAwait(false)).ErrorCode is null)
        {
            Task over = scope.Lose(announced);
            LogKept(visit.Id, Show(request.Namespace), _options.PublisherReturnTime);
            await Task.WhenAny(over, Task.Delay(_options.PublisherReturnTime, _options.Time, visit.Stopping)).ConfigureAwait(false);
        }

        scope.Withdraw(announced);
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
        else if (!await TrySubscribeAsync(visit, scope, request).ConfigureAwait(false))
        {
            LogMissing(visit.Id, Show(request.Track));
            await request.RejectAsync(RequestError.DoesNotExist).ConfigureAwait(false);
        }
    }

    /// <summary>Returns false if nobody publishes the track, or if it has just ended.</summary>
    private async Task<bool> TrySubscribeAsync(Visit visit, RelayScope scope, SubscribeRequest request)
    {
        RelayedTrack relayed;
        while (!(relayed = scope.Tracks.GetOrAdd(request.Track, name => new(name, _options))).TryEnter())
        {
            scope.Tracks.TryRemove(new(request.Track, relayed)); // It's given up at this moment, so this needs a new one.
        }

        Publication? publication = null;
        try
        {
            if (relayed.TrySearch())
            {
                Search(visit, scope, relayed);
            }

            // Section "Subscriber Interactions": the relay has to have the track before SUBSCRIBE_OK.
            if (await relayed.Track.ConfigureAwait(false) is not { } track || !await relayed.WaitForPublisherAsync().ConfigureAwait(false))
            {
                return false;
            }

            await track.AddSubscriberAsync(
                async (largest, properties, _) => publication = await request.AcceptAsync(new() { LargestObject = largest }, properties, track).ConfigureAwait(false)).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            relayed.Leave(); // It has just ended or started over.
            return false;
        }

        LogSubscribed(visit.Id, Show(relayed.Name));
        publication!.Over.Register(() =>
        {
            relayed.Leave();
            if (publication.Status == PublishDoneStatus.TooFarBehind)
            {
                LogTooFarBehind(visit.Id, Show(relayed.Name));
            }
            else
            {
                LogUnsubscribed(visit.Id, Show(relayed.Name));
            }
        });
        return true;
    }

    /// <summary>
    /// Asks all that have announced the track's namespace for it. The first one that agrees is enough to go on. If one of them was lost, it's asked when it's back.
    /// </summary>
    private void Search(Visit subscriber, RelayScope scope, RelayedTrack relayed)
    {
        foreach (Visit visit in scope.FindPublishers(relayed.Name))
        {
            Ask(visit, scope, relayed);
        }

        subscriber.Start(async () =>
        {
            await scope.WaitForLostAsync(relayed.Name).ConfigureAwait(false);
            EndAsking(scope, relayed, RelayedTrack.Others);
        });
    }

    private void Ask(Visit visit, RelayScope scope, RelayedTrack relayed)
    {
        if (relayed.TryAsk(visit.Id))
        {
            visit.Start(() => TakeAsync(visit, scope, relayed));
        }
    }

    private async Task TakeAsync(Visit visit, RelayScope scope, RelayedTrack relayed)
    {
        Subscription? taken = await AskAsync(visit, relayed).ConfigureAwait(false);
        var publisher = new TrackPublisher(visit.Id, isAskedFor: true);
        bool isWanted = taken is not null && (relayed.TryClaim(publisher) || (await relayed.Track.ConfigureAwait(false) is not null && relayed.TryJoin(publisher, taken.Answer.Parameters.LargestObject)));
        EndAsking(scope, relayed, visit.Id);
        if (isWanted)
        {
            await ForwardAsync(visit, publisher, scope, relayed, taken!, taken!.Answer.Parameters.LargestObject, taken.Answer.Properties).ConfigureAwait(false);
        }
        else
        {
            taken?.Cancel();
        }
    }

    private static void EndAsking(RelayScope scope, RelayedTrack relayed, long session)
    {
        if (relayed.EndAsking(session) && relayed.TryClaim(publisher: null))
        {
            scope.Tracks.TryRemove(new(relayed.Name, relayed)); // First, because someone could publish it from here on.
            relayed.Start(joiner: null);
        }
    }

    /// <summary>Returns null if the publisher doesn't have the track.</summary>
    private async Task<Subscription?> AskAsync(Visit publisher, RelayedTrack relayed)
    {
        using var patience = new CancellationTokenSource(_options.PublisherTimeout, _options.Time);
        LogAsking(publisher.Id, Show(relayed.Name));
        try
        {
            bool wantsMissed = relayed.Joiner is null ? _options.MaxNewestGroupSize > 0 : relayed.IsWaiting;
            TrackStart start = wantsMissed ? TrackStart.CurrentGroup : TrackStart.NextObject;
            return await publisher.Session.SubscribeAsync(relayed.Name, start, Delivery.Complete, isForRelay: true, patience.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            LogNoAnswer(publisher.Id, Show(relayed.Name));
        }
        catch (Exception e) when (e is MoqtException or InvalidOperationException)
        {
            // Not its own words, which can have anything in them. Without an answer, it has left, or its draft doesn't allow the name.
            LogNotThere(publisher.Id, Show(relayed.Name), (e as RequestException)?.Error);
        }

        return null;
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

    [LoggerMessage(LogLevel.Warning, "Session {Session} was lost, so {Track} waits {Time} for a publisher.")]
    private partial void LogLost(long session, object track, TimeSpan time);

    [LoggerMessage(LogLevel.Warning, "Session {Session} has started {Track} over, and no other one goes on with it.")]
    private partial void LogStartedOver(long session, object track);

    [LoggerMessage(LogLevel.Warning, "Session {Session} was too slow for {Track}, so its subscription was ended.")]
    private partial void LogTooFarBehind(long session, object track);

    [LoggerMessage(LogLevel.Debug, "Session {Session} subscribed to {Track}.")]
    private partial void LogSubscribed(long session, object track);

    [LoggerMessage(LogLevel.Debug, "Session {Session} doesn't get {Track} any more.")]
    private partial void LogUnsubscribed(long session, object track);

    [LoggerMessage(LogLevel.Debug, "Session {Session} announced {Namespace}.")]
    private partial void LogAnnounced(long session, object @namespace);

    [LoggerMessage(LogLevel.Debug, "Session {Session} has gone without a word, so {Namespace} stays for {Time}.")]
    private partial void LogKept(long session, object @namespace, TimeSpan time);

    [LoggerMessage(LogLevel.Debug, "Session {Session} doesn't announce {Namespace} any more.")]
    private partial void LogWithdrawn(long session, object @namespace);

    [LoggerMessage(LogLevel.Debug, "Session {Session} looks for namespaces in {Namespace}.")]
    private partial void LogSearching(long session, object @namespace);

    [LoggerMessage(LogLevel.Debug, "Session {Session} is asked for {Track}.")]
    private partial void LogAsking(long session, object track);

    [LoggerMessage(LogLevel.Debug, "Session {Session} doesn't send {Track}: {Error}.")]
    private partial void LogNotThere(long session, object track, RequestError? error);

    [LoggerMessage(LogLevel.Warning, "Session {Session} didn't say in time whether it has {Track}.")]
    private partial void LogNoAnswer(long session, object track);

    [LoggerMessage(LogLevel.Debug, "Nobody wants {Track} any more, so session {Session} can stop sending it.")]
    private partial void LogUnused(object track, long session);

    [LoggerMessage(LogLevel.Debug, "Session {Session} isn't allowed to {Action} {Track}.")]
    private partial void LogForbidden(long session, string action, object track);

    [LoggerMessage(LogLevel.Debug, "Session {Session} asked for {Track}, which nobody publishes.")]
    private partial void LogMissing(long session, object track);

    [LoggerMessage(LogLevel.Warning, "Session {Session} was silent the longest of those that publish {Track}, so session {Other} takes its place.")]
    private partial void LogReplaced(long session, object track, long other);
}
