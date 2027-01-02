using System.Collections.Concurrent;
using System.Net;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading.Channels;
using MoQT.NET.Quic;
using MoQT.NET.WebTransport;

namespace MoQT.NET;

/// <summary>A connection to another side that speaks MoQT, like a relay. Dispose of it to end it.</summary>
/// <remarks>Drafts 18, 22 and 23, section "Session initialization": each side opens a control stream, which starts with its setup message.</remarks>
public sealed class MoqtSession : IAsyncDisposable
{
    private const int DefaultPort = 443; // Section "MOQT URI Scheme"
    private const ulong PaddingType = 0x132B3E28;
    private const int MaxEarlyDatagrams = 1000; // Which have overtaken the message that names their track. Each track only keeps some of them.

    private readonly ITransportConnection _connection;
    private readonly SubscriptionTable _subscriptions;
    private readonly Channel<SubscribeRequest> _requests;
    private readonly Channel<PublishRequest> _offers = Channel.CreateUnbounded<PublishRequest>(); // Offers are counted until they're over.
    private readonly Channel<AnnounceRequest> _announcements;
    private readonly Channel<SearchRequest> _searches;
    private readonly HashSet<ulong> _earlyRequestIds = [];
    private readonly ConcurrentDictionary<TrackName, object> _published = new(); // With whatever claimed the track.
    private readonly ConcurrentDictionary<Publication, Task> _publications = new(); // Each until both sides have ended it.
    private readonly List<TrackName> _askedPrefixes = []; // Of the namespaces that the other side has asked for.
    private readonly JoinTable _joins;
    private readonly ConcurrentDictionary<ulong, TaskCompletionSource<TransportReader?>> _missed = []; // The streams of older objects that this side has asked for, by request.
    private readonly bool _isServer;
    private readonly MoqtOptions _options;
    private readonly TaskCompletionSource<SetupMessage> _peerSetup = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<MoqtException> _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<GoawayMessage> _goaway = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<GoawayMessage> _ownGoaway = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _streamsTaken = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private MoqtException? _error;
    private ulong _nextRequestId;
    private ulong _nextPeerRequestId;
    private ulong _afterPeerRequests;
    private ulong _lastAlias;
    private int _streamCount = 1; // Accepting streams counts as one, so that this is 0 when all of them have been taken.
    private int _datagramCount;
    private int _offerCount;

    private MoqtSession(ITransportConnection connection, bool isServer, MoqtOptions options)
    {
        _connection = connection;
        _isServer = isServer;
        _options = options;
        _requests = Channel.CreateBounded<SubscribeRequest>(options.MaxPendingRequests);
        _announcements = Channel.CreateBounded<AnnounceRequest>(options.MaxPendingRequests);
        _searches = Channel.CreateBounded<SearchRequest>(options.MaxPendingRequests);
        _subscriptions = new(options.Time, connection.Draft.HasOneSubscriptionPerTrack);
        _joins = new(options.Time);
        (_nextRequestId, _nextPeerRequestId) = isServer ? (1ul, 0ul) : (0ul, 1ul); // Section "Request ID"
        _afterPeerRequests = _nextPeerRequestId;
        GoingAway = WaitForGoawayAsync();
        RequestedAddress = connection.RequestedAddress;
        MoqtMemory.SessionStarted();
    }

    /// <summary>The draft that both sides use.</summary>
    public MoqtDraft Draft => _connection.Draft;

    /// <summary>
    /// The address that the client asked for, like moqt://example.com/app?token=1, or with https:// if it connected over WebTransport, as browsers do.
    /// Null on the client's side, and if the client didn't name a server.
    /// </summary>
    /// <remarks>
    /// <see cref="Uri.AbsolutePath"/> and <see cref="Uri.Query"/> have exactly what the client sent. So a path can still have ".." in it, and nothing is unescaped.
    /// The query can hold a token, so don't write the address to a log. The client can claim any address, also one of another server.
    /// </remarks>
    public Uri? RequestedAddress { get; private set; }

    /// <summary>The website whose page connected, like https://example.com. Null if the client doesn't say, which only browsers have to.</summary>
    /// <remarks>
    /// A browser tells the truth here, but any other client can send whatever it wants. So this doesn't prove who connects.
    /// It's the word "null" if the browser doesn't want to name the website, for example of a page that was opened from a file.
    /// </remarks>
    public string? Origin => _connection.Origin;

    internal IPAddress? RemoteAddress => _connection.RemoteAddress;

    internal bool IsForRelay => _options.IsForRelay;

    /// <summary>What the connection has done so far, for a log for example. After the session's end, these are its last figures.</summary>
    /// <remarks>It asks the thread that handles the connection, and waits for the answer. That's fine once a second, but not for each object.</remarks>
    public MoqtStatistics GetStatistics() => _connection.GetStatistics();

    /// <summary>The setup message from the other side.</summary>
    internal SetupMessage PeerSetup => _peerSetup.Task.Result;

    /// <summary>Completes when the session has ended, with the reason. It never fails.</summary>
    /// <remarks>
    /// If <see cref="MoqtException.ErrorCode"/> is 0, one of the sides ended the session on purpose, for example by disposing of it.
    /// Any other code is an error. Without a code the connection was lost, or a browser closed it without giving its reason in time.
    /// </remarks>
    public Task<MoqtException> Closed => _closed.Task;

    /// <summary>
    /// Completes if the other side asks for a new session, with the address of its server. Null means that it stays the same, or can't be used.
    /// What's going on in this one can still be finished, but new requests fail. Dispose of it when you've moved, because the other side may not wait for long.
    /// </summary>
    /// <remarks>Without such a goodbye, this never completes. So wait for <see cref="Closed"/> as well.</remarks>
    public Task<Uri?> GoingAway { get; }

    internal Task<GoawayMessage> Goaway => _goaway.Task;

    /// <summary>Connects to a relay or another server.</summary>
    /// <param name="server">Its address, like moqt://relay.example.com/app, or with https:// to connect over WebTransport. The port is 443 if there is none.</param>
    /// <param name="options">How to connect, if the defaults don't fit.</param>
    /// <param name="cancellationToken">Gives up on connecting. That also happens by itself after <see cref="MoqtOptions.HandshakeTimeout"/>.</param>
    /// <exception cref="ArgumentException">The address can't be used, or the options don't fit each other.</exception>
    /// <exception cref="MoqtException">There is no answer, or no draft that both sides know, or MsQuic isn't installed.</exception>
    public static async Task<MoqtSession> ConnectAsync(Uri server, MoqtOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(server);
        options ??= new();
        ThrowIfNoServer(server, nameof(server));
        options.ThrowIfUnusable();
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(options.HandshakeTimeout);
        try
        {
            bool overHttp = server.Scheme == Uri.UriSchemeHttps;
            var address = SetupMessage.For(server);
            QuicConnection quic = await QuicConnection.ConnectAsync(
                server.IdnHost, (ushort)(server.Port < 0 ? DefaultPort : server.Port), options, limit.Token, overHttp).ConfigureAwait(false);
            ITransportConnection connection = overHttp ? await WebTransportHandshake.ConnectAsync(quic, address, options, limit.Token).ConfigureAwait(false) : quic;
            return await StartAsync(connection, isServer: false, overHttp ? new() : address, limit.Token, options).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new MoqtException("The server didn't start the session in time.");
        }
    }

    /// <summary>Exchanges setup messages. If that fails, the connection is closed.</summary>
    /// <param name="connection">The connection, which the session takes over.</param>
    /// <param name="isServer">Whether this side accepted the connection.</param>
    /// <param name="setup">What to send. Only a client over plain QUIC names an authority and a path.</param>
    /// <param name="cancellationToken">Gives up on the session.</param>
    /// <param name="options">What the application chose. Without this, it also takes offers.</param>
    internal static async Task<MoqtSession> StartAsync(
        ITransportConnection connection, bool isServer, SetupMessage setup, CancellationToken cancellationToken, MoqtOptions? options = null)
    {
        var session = new MoqtSession(connection, isServer, options ?? new() { AcceptsOffers = true });
        var writer = new MessageWriter(session.Draft);
        setup.Write(writer);
        _ = session.RunAsync(session.OpenControlStreamAsync(writer));
        _ = session.RunAsync(session.AcceptStreamsAsync());
        _ = session.RunAsync(session.ReadDatagramsAsync());
        try
        {
            await Task.WhenAny(session._peerSetup.Task, session.Closed).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            await session.CloseAsync().ConfigureAwait(false);
            throw;
        }

        return session._peerSetup.Task.IsCompleted ? session : throw await session.Closed.ConfigureAwait(false);
    }

    /// <summary>
    /// Ends the session. Whatever isn't sent by now is lost.
    /// If tracks have ended, this first waits until their subscribers have all of them, but for <see cref="MoqtOptions.CloseTimeout"/> at most.
    /// A subscriber whose application reads more slowly than that can lose the end of a track.
    /// </summary>
    /// <remarks>
    /// Draft 22, section "Graceful Request Stream Closure": after PUBLISH_DONE, the subscriber "SHOULD then send a FIN".
    /// Before that, closing the connection could drop what its transport has acknowledged but not handed on.
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        IEnumerable<Task> ending = _publications.Where(one => one.Key.HasEnded).Select(one => one.Value);
        await Task.WhenAll(ending).WaitAsync(_options.CloseTimeout, _options.Time).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await CloseAsync().ConfigureAwait(false);
    }

    internal async Task CloseAsync() => await EndAsync(new QuicException("The session was closed.", errorCode: 0) { IsLocal = true }).ConfigureAwait(false);

    /// <summary>
    /// Asks the other side to move to a new session, for example before a server restarts. Its new requests are turned down from here on.
    /// Completes when it has closed this session, or closes it when the time is up. To close it any earlier, dispose of it.
    /// </summary>
    /// <remarks>Drafts 18, 22 and 23, section "GOAWAY".</remarks>
    /// <param name="timeout">How long the other side has, or null for as long as it needs.</param>
    /// <param name="newServer">Where the new session is, like moqt://relay.example.com/app, or null if that's where this one is. Only a server can name one, and with https:// if the client uses WebTransport.</param>
    /// <exception cref="InvalidOperationException">The other side was asked before.</exception>
    public async Task GoAwayAsync(TimeSpan? timeout = null, Uri? newServer = null)
    {
        TimeSpan limit = timeout ?? TimeSpan.FromMilliseconds(int.MaxValue);
        TimeLimit.ThrowIfOutOfRange(limit, name: nameof(timeout));
        if (newServer is not null)
        {
            ThrowIfNoServer(newServer, nameof(newServer));
            ArgumentOutOfRangeException.ThrowIfGreaterThan(Encoding.UTF8.GetByteCount(newServer.AbsoluteUri), _isServer ? GoawayMessage.MaxUriLength : 0, nameof(newServer));
        }

        if (!_ownGoaway.TrySetResult(new(newServer?.AbsoluteUri ?? "", timeout is null ? 0 : (ulong)limit.TotalMilliseconds)))
        {
            throw new InvalidOperationException("The other side was asked before.");
        }

        try
        {
            await Closed.WaitAsync(timeout ?? Timeout.InfiniteTimeSpan, _options.Time).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            await EndAsync(new SessionException(SessionError.GoawayTimeout, "The other side didn't close the session in time.")).ConfigureAwait(false);
        }
    }

    /// <summary>Waits for each track that the other side asks for, until the session ends. Each one needs an answer.</summary>
    /// <param name="cancellationToken">Stops waiting. Another loop can go on after it.</param>
    public IAsyncEnumerable<SubscribeRequest> ReadRequestsAsync(CancellationToken cancellationToken = default) => _requests.Reader.ReadAllAsync(cancellationToken);

    /// <summary>Waits for each track that the other side offers, until the session ends. Each one needs an answer.</summary>
    /// <param name="cancellationToken">Stops waiting. Another loop can go on after it.</param>
    /// <exception cref="InvalidOperationException"><see cref="MoqtOptions.AcceptsOffers"/> wasn't set.</exception>
    public IAsyncEnumerable<PublishRequest> ReadOffersAsync(CancellationToken cancellationToken = default) =>
        _options.AcceptsOffers || _options.IsForRelay ? _offers.Reader.ReadAllAsync(cancellationToken) : throw new InvalidOperationException("This session was started without AcceptsOffers.");

    /// <summary>Waits for each namespace that the other side announces, until the session ends. Each one needs an answer.</summary>
    internal IAsyncEnumerable<AnnounceRequest> ReadAnnouncementsAsync(CancellationToken cancellationToken) => _announcements.Reader.ReadAllAsync(cancellationToken);

    /// <summary>Waits for each question for namespaces, until the session ends. Each one needs an answer.</summary>
    internal IAsyncEnumerable<SearchRequest> ReadSearchesAsync(CancellationToken cancellationToken) => _searches.Reader.ReadAllAsync(cancellationToken);

    /// <summary>Asks the other side for a track, from its next object on.</summary>
    /// <inheritdoc cref="SubscribeAsync(TrackName, TrackStart, Delivery?, CancellationToken)"/>
    public async Task<SubscribedTrack> SubscribeAsync(TrackName track, Delivery? delivery = null, CancellationToken cancellationToken = default) =>
        await SubscribeAsync(track, TrackStart.NextObject, delivery, cancellationToken).ConfigureAwait(false);

    /// <summary>Asks the other side for a track.</summary>
    /// <param name="track">The track's name.</param>
    /// <param name="start">Where to start if the track already goes on.</param>
    /// <param name="delivery">What happens to the track's data when this side is slow. Without this, everything arrives.</param>
    /// <param name="cancellationToken">Gives up on an answer.</param>
    /// <exception cref="RequestException">The other side doesn't have the track, or doesn't allow it.</exception>
    /// <exception cref="MoqtException">The session has ended.</exception>
    /// <exception cref="InvalidOperationException">The track's name is empty and the session uses draft 23.</exception>
    public async Task<SubscribedTrack> SubscribeAsync(TrackName track, TrackStart start, Delivery? delivery = null, CancellationToken cancellationToken = default) =>
        new(await SubscribeAsync(track, start, delivery ?? Delivery.Complete, isForRelay: false, cancellationToken).ConfigureAwait(false));

    /// <summary>Does the same. For a relay, nothing waits for the older objects, which come from <see cref="Subscription.Missed"/>.</summary>
    internal async Task<Subscription> SubscribeAsync(TrackName track, TrackStart start, Delivery delivery, bool isForRelay, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(track);
        ThrowIfEmptyName(track);
        MessageParameters parameters = delivery.ToParameters();
        if (start == TrackStart.CurrentGroup)
        {
            // Draft 23, section "Joining an Ongoing Track": the next object, and what came before it in the current group, which is the first one back.
            parameters.Filter = new(LocationFilterType.NextObject);
            parameters.Fill = CurrentGroup;
        }

        return await RequestTrackAsync(track, parameters, cancellationToken, isForRelay).ConfigureAwait(false);
    }

    /// <summary>
    /// Tells the other side, usually a relay, that this side has tracks in a namespace. It can ask for them from then on, which <see cref="ReadRequestsAsync"/>
    /// returns. A track that was offered with <see cref="PublishAsync(PublishedTrack, CancellationToken)"/> doesn't need this.
    /// </summary>
    /// <param name="namespaceFields">The fields of the namespace, as in <see cref="TrackName"/>. It's also for all namespaces that start with them.</param>
    /// <param name="cancellationToken">Gives up on an answer.</param>
    /// <returns>What to dispose of to withdraw it.</returns>
    /// <exception cref="RequestException">The other side doesn't allow it, or doesn't support it.</exception>
    /// <exception cref="MoqtException">The session has ended.</exception>
    public async Task<Announcement> AnnounceAsync(string[] namespaceFields, CancellationToken cancellationToken = default)
    {
        var name = new TrackName(namespaceFields, "");
        name.ThrowIfSessionLevel(nameof(namespaceFields));
        var message = new NamespaceRequestMessage(RequestType.PublishNamespace, name);
        return await RequestAsync(id => (writer, _) => message.Write(writer, id), RequestOkMessage.Type, Start, cancellationToken).ConfigureAwait(false);

        Announcement Start(RequestStream request, ReadOnlyMemory<byte> body)
        {
            RequestOkMessage.Read(body.Span, Draft, ParameterScope.PublishOk);
            var announcement = new Announcement(request, name);
            _ = RunAsync(announcement.RunAsync());
            return announcement;
        }
    }

    /// <summary>
    /// Looks for the namespaces that the other side has, like ["cameras", "garden"], to find out which tracks there can be. Those that are there come first,
    /// and then each one that comes or goes. It ends when the other side stops telling or the session ends, and every namespace goes before that.
    /// To stop it, leave the loop.
    /// </summary>
    /// <param name="prefix">The fields that the namespaces start with. Without any, all of them are found.</param>
    /// <param name="cancellationToken">Stops it too.</param>
    /// <exception cref="RequestException">The other side doesn't tell, or not about these. Before draft 23, it also refuses to tell about the same ones twice at once.</exception>
    /// <exception cref="MoqtException">The session ended before there was an answer, or there are more namespaces than <see cref="MoqtOptions.MaxFoundNamespaces"/>.</exception>
    public IAsyncEnumerable<NamespaceChange> FindNamespacesAsync(string[] prefix, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(prefix);
        return SearchAsync(new NamespaceRequestMessage(RequestType.SubscribeNamespace, new(prefix, "")), cancellationToken);
    }

    /// <summary>Asks the other side for a track. Fails with a <see cref="RequestException"/> if it says no.</summary>
    internal async Task<Subscription> RequestTrackAsync(TrackName track, MessageParameters parameters, CancellationToken cancellationToken, bool isForRelay = false)
    {
        using var giveUp = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _subscriptions.StartRequest(track, giveUp);
        ulong? requestId = null;
        bool isJoining = false, wantsMissed = parameters.Fill is not null;
        if (_connection.Draft.HasJoiningFetch)
        {
            parameters.Fill = null; // That has a request of its own, which follows the answer to this one.
        }

        try
        {
            return await RequestAsync(
                id =>
                {
                    requestId = id;
                    if (parameters.Fill is not null)
                    {
                        _missed[id] = new(TaskCreationOptions.RunContinuationsAsynchronously); // Before the request goes out, because the stream can come before the answer.
                    }

                    return new SubscribeMessage(id, track, parameters).Write;
                }, SubscribeOkMessage.Type, Start, giveUp.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            cancellationToken.ThrowIfCancellationRequested();
            throw new RequestException(new(RequestError.DuplicateSubscription, "The other side offered the track, and that was accepted."));
        }
        finally
        {
            _subscriptions.EndRequest(giveUp);
            if (!isJoining && requestId is { } id && _missed.TryRemove(id, out TaskCompletionSource<TransportReader?>? missed) && !missed.TrySetResult(null))
            {
                (await missed.Task.ConfigureAwait(false))!.Cancel(); // They have come already, but there's nothing to add them to.
            }
        }

        Subscription Start(RequestStream request, ReadOnlyMemory<byte> body)
        {
            var subscription = new Subscription(request, track, SubscribeOkMessage.Read(body.Span, _connection.Draft), _connection.Draft, NextRequestId, parameters, _connection.Pool, _options);
            if (new MessageReader(subscription.Answer.Properties).SkipProperties())
            {
                // Section "Mandatory Track Properties"
                throw new MoqtException("The track has a mandatory property that this library doesn't know.");
            }

            isJoining = wantsMissed && subscription.ExpectMissed(isForRelay);
            _subscriptions.Add(subscription);
            _ = RunAsync(RunSubscriptionAsync(subscription, checkRequestId: null));
            if (isJoining)
            {
                ulong id = requestId!.Value;
                _ = RunAsync(_connection.Draft.HasJoiningFetch ? FetchMissedAsync(subscription, id) : TakeMissedAsync(subscription, id, _missed[id]));
            }

            return subscription;
        }
    }

    /// <summary>Offers a track to the other side, which gets it from here on if it agrees. The same track can go to other sessions too.</summary>
    /// <param name="track">The track. It goes on when this session ends.</param>
    /// <param name="cancellationToken">Gives up on an answer.</param>
    /// <exception cref="RequestException">The other side doesn't want the track, or its answer has held up the track for longer than <see cref="PublishedTrack.SubscriberTimeout"/>.</exception>
    /// <exception cref="MoqtException">The session has ended.</exception>
    /// <exception cref="InvalidOperationException">The track's name is empty and the session uses draft 23.</exception>
    public async Task PublishAsync(PublishedTrack track, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(track);
        ThrowIfEmptyName(track.Name);
        await track.AddSubscriberAsync(
            (largest, properties, withdrawn) => PublishAsync(track.Name, new() { LargestObject = largest }, properties, withdrawn, track), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Draft 23, section "Track Naming": a track's name can't be empty. This stops before anything is sent, so the session goes on.</summary>
    private void ThrowIfEmptyName(TrackName track)
    {
        if (Draft.ForbidsEmptyTrackName && track.HasEmptyName)
        {
            throw new InvalidOperationException("Draft 23 doesn't allow an empty track name.");
        }
    }

    /// <summary>Offers a track to the other side. Fails with a <see cref="RequestException"/> if it says no.</summary>
    /// <param name="track">The track.</param>
    /// <param name="parameters">How the subscription starts out, unless the draft leaves that to the answer, and the largest object that the track has had.</param>
    /// <param name="properties">The track's own properties, as keys and values.</param>
    /// <param name="cancellationToken">Gives up on an answer.</param>
    /// <param name="source">What may have older objects of the track.</param>
    internal async Task<Publication> PublishAsync(
        TrackName track, MessageParameters parameters, byte[] properties, CancellationToken cancellationToken, PublishedTrack? source = null)
    {
        ulong alias = Interlocked.Increment(ref _lastAlias), requestId = 0;
        object claim = new();
        StartPublishing(track, claim);
        try
        {
            return await RequestAsync(
                id => new PublishMessage(requestId = id, track, alias, parameters, properties).Write, RequestOkMessage.Type, Start, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            StopPublishing(track, claim);
            throw;
        }

        Publication Start(RequestStream request, ReadOnlyMemory<byte> body)
        {
            MessageParameters answer = RequestOkMessage.Read(body.Span, _connection.Draft, ParameterScope.PublishOk).Parameters;
            return StartPublication(
                requestId, request, alias, _connection.Draft.ChooseWishes(parameters, answer), parameters.LargestObject, properties, source, () => StopPublishing(track, claim));
        }
    }

    private async IAsyncEnumerable<NamespaceChange> SearchAsync(NamespaceRequestMessage message, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        NamespaceSearch search = await RequestAsync(id => (writer, _) => message.Write(writer, id), RequestOkMessage.Type, Start, cancellationToken).ConfigureAwait(false);
        using CancellationTokenRegistration stop = cancellationToken.UnsafeRegister(static search => ((NamespaceSearch)search!).Cancel(), search);
        try
        {
            while (await ReadAsync().ConfigureAwait(false) is { } change)
            {
                yield return change;
            }

            cancellationToken.ThrowIfCancellationRequested();

            // Section "Namespace Subscription State Management": "as though each active namespace received a NAMESPACE_DONE".
            foreach (NamespaceChange known in search.Known)
            {
                yield return known with { IsPublished = false };
            }
        }
        finally
        {
            search.Cancel();
        }

        NamespaceSearch Start(RequestStream request, ReadOnlyMemory<byte> body)
        {
            RequestOkMessage.Read(body.Span, Draft, ParameterScope.PublishOk);
            return new(request, message.Namespace, Draft, _options.MaxFoundNamespaces);
        }

        async Task<NamespaceChange?> ReadAsync()
        {
            try
            {
                return await search.ReadAsync().ConfigureAwait(false);
            }
            catch (QuicException)
            {
                return null; // One of the sides has ended it, or the session.
            }
            catch (SessionException e)
            {
                await EndAsync(e).ConfigureAwait(false);
                throw;
            }
        }
    }

    private static bool IsServer(Uri uri) => uri.IsAbsoluteUri && (uri.Scheme == "moqt" || uri.Scheme == Uri.UriSchemeHttps) && uri.Host != "";

    private static void ThrowIfNoServer(Uri uri, string name)
    {
        if (!IsServer(uri))
        {
            throw new ArgumentException("The address isn't like moqt://relay.example.com/app or https://relay.example.com/app.", name);
        }
    }

    private RequestException TooMany() =>
        new(new(RequestError.ExcessiveLoad, "Too many requests are waiting.", _options.RetryAfter == Timeout.InfiniteTimeSpan ? null : _options.RetryAfter));

    private async Task<Uri?> WaitForGoawayAsync() =>
        Uri.TryCreate((await Goaway.ConfigureAwait(false)).Uri, UriKind.Absolute, out Uri? server) && IsServer(server) ? server : null;

    /// <summary>Only take one for a message that's on its way, because the other side can expect them all.</summary>
    private ulong NextRequestId() => Interlocked.Add(ref _nextRequestId, 2) - 2;

    private async Task<T> RequestAsync<T>(
        Func<ulong, Action<MessageWriter, MoqtDraft>> write, ulong answerType, Func<RequestStream, ReadOnlyMemory<byte>, T> start, CancellationToken cancellationToken)
    {
        if (Goaway.IsCompleted)
        {
            throw new RequestException(new(RequestError.GoingAway, "The other side has asked for a new session."));
        }

        ITransportStream stream = await _connection.OpenStreamAsync(bidirectional: true, RequestStream.Priority, cancellationToken).ConfigureAwait(false);
        var request = new RequestStream(stream, _connection.Draft, _isServer);
        using CancellationTokenRegistration giveUp = cancellationToken.UnsafeRegister(static request => ((RequestStream)request!).Cancel(), request);
        try
        {
            await request.SendAsync(writer => write(NextRequestId())(writer, _connection.Draft)).ConfigureAwait(false);
            (ulong? type, ReadOnlyMemory<byte> body) = await request.ReadAsync().ConfigureAwait(false);
            if (type is null or RequestErrorMessage.Type)
            {
                RequestErrorMessage error = type is null
                    ? new(RequestError.InternalError, "There was no answer.")
                    : RequestErrorMessage.Read(body.Span, _isServer, _connection.Draft);
                await request.SendAsync(endStream: true).ConfigureAwait(false);
                throw new RequestException(error);
            }

            return start(request, type == answerType ? body : throw RequestStream.Unexpected(type, isPublisher: answerType == RequestOkMessage.Type));
        }
        catch (Exception e) when (e is not RequestException)
        {
            request.Cancel();
            cancellationToken.ThrowIfCancellationRequested();
            if (e is SessionException)
            {
                await EndAsync(e).ConfigureAwait(false);
            }

            throw;
        }
    }

    /// <summary>Waits for a part of the session's work. If it fails, so does the whole session.</summary>
    private async Task RunAsync(Task work)
    {
        try
        {
            await work.ConfigureAwait(false);
        }
        catch (Exception e)
        {
            await EndAsync(e).ConfigureAwait(false);
        }
    }

    private async Task RunSubscriptionAsync(Subscription subscription, Action<ulong>? checkRequestId)
    {
        await subscription.RunAsync(checkRequestId, _streamsTaken.Task).ConfigureAwait(false);
        _subscriptions.Remove(subscription);
        if (checkRequestId is not null)
        {
            Interlocked.Decrement(ref _offerCount);
        }
    }

    internal async Task EndAsync(Exception error)
    {
        MoqtException cause = error is SessionException or QuicException
            ? (MoqtException)error
            : new SessionException(SessionError.InternalError, $"A fault of this library: {error.Message}", error);
        Interlocked.CompareExchange(ref _error, cause, null); // The first error is the cause of any others.
        SessionError code = (cause as SessionException)?.Error ?? SessionError.NoError;
        QuicException reason = await _connection.CloseAsync((ulong)_connection.Draft.ToKnown(code)).ConfigureAwait(false);
        if (_closed.TrySetResult(reason.IsLocal ? _error : reason))
        {
            MoqtMemory.SessionEnded();
        }

        _requests.Writer.TryComplete();
        _offers.Writer.TryComplete();
        _announcements.Writer.TryComplete();
        _searches.Writer.TryComplete();
    }

    private async Task OpenControlStreamAsync(MessageWriter setup)
    {
        // Section "Scheduling Algorithm": control streams go before all others.
        ITransportStream stream = await _connection.OpenStreamAsync(bidirectional: false, priority: ushort.MaxValue, CancellationToken.None).ConfigureAwait(false);
        await setup.SendAsync(stream).ConfigureAwait(false);
        if (await Task.WhenAny(_ownGoaway.Task, stream.WritingEnded).ConfigureAwait(false) == _ownGoaway.Task)
        {
            WriteGoaway(setup);
            await setup.SendAsync(stream).ConfigureAwait(false);
        }

        await stream.WritingEnded.ConfigureAwait(false);
        throw new SessionException(SessionError.ClosedControlStream, "The other side stopped reading the control stream.");
    }

    private void WriteGoaway(MessageWriter writer)
    {
        lock (_earlyRequestIds)
        {
            _ownGoaway.Task.Result.Write(writer, _connection.Draft.HasRequestIdInGoaway ? _afterPeerRequests : null);
        }
    }

    private async Task AcceptStreamsAsync()
    {
        try
        {
            Task earlier = Task.CompletedTask;
            while (true)
            {
                ITransportStream stream = await _connection.AcceptStreamAsync(CancellationToken.None).ConfigureAwait(false);
                Interlocked.Increment(ref _streamCount);
                var handedOn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _ = RunAsync(ReadStreamAsync(stream, earlier, handedOn));
                earlier = WaitForAsync(handedOn.Task, earlier);
            }
        }
        finally
        {
            FinishStream();
        }
    }

    /// <summary>A stream only counts as earlier for a while after it has arrived, so that one without a header doesn't hold up the others for ever.</summary>
    private async Task WaitForAsync(Task handedOn, Task earlier)
    {
        await handedOn.WaitAsync(_options.ReorderingTimeout, _options.Time).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await earlier.ConfigureAwait(false);
    }

    /// <summary>Finds out what a stream is for.</summary>
    /// <param name="stream">The stream.</param>
    /// <param name="earlier">Completes when all streams before this one have been handed on, or have had enough time for it.</param>
    /// <param name="handedOn">Completed here when this one has, or doesn't have objects.</param>
    private async Task ReadStreamAsync(ITransportStream stream, Task earlier, TaskCompletionSource handedOn)
    {
        try
        {
            if (_streamCount - 1 <= _options.MaxWaitingStreams)
            {
                await ReadStreamAsync(stream, new TransportReader(stream, _connection.Draft), earlier, handedOn).ConfigureAwait(false);
                return;
            }

            stream.StopReading((ulong)StreamError.ExcessiveLoad);
            if (stream.IsBidirectional)
            {
                stream.Reset((ulong)StreamError.ExcessiveLoad);
            }
        }
        catch (QuicException)
        {
            // Reset before it said what it's for.
        }
        finally
        {
            handedOn.TrySetResult();
            FinishStream();
        }
    }

    private void FinishStream()
    {
        if (Interlocked.Decrement(ref _streamCount) == 0)
        {
            _streamsTaken.SetResult();
        }
    }

    private async Task ReadStreamAsync(ITransportStream stream, TransportReader reader, Task earlier, TaskCompletionSource handedOn)
    {
        if (stream.IsBidirectional)
        {
            handedOn.SetResult();
        }

        ulong? type = await reader.ReadNumberAsync().ConfigureAwait(false);
        if (type == SetupMessage.Type && !stream.IsBidirectional)
        {
            handedOn.SetResult();
            await ReadControlStreamAsync(reader).ConfigureAwait(false);
        }
        else if (type is { } known && SubgroupHeader.IsType(known) && !stream.IsBidirectional)
        {
            await _peerSetup.Task.ConfigureAwait(false); // Objects can arrive before the control stream.
            await ReadSubgroupAsync(reader, known, earlier).ConfigureAwait(false);
        }
        else if (type is { } request && RequestStream.IsType(request) && stream.IsBidirectional)
        {
            await _peerSetup.Task.ConfigureAwait(false);
            await ReadRequestAsync(new RequestStream(stream, _connection.Draft, _isServer, reader), request, await reader.ReadBodyAsync().ConfigureAwait(false)).ConfigureAwait(false);
        }
        else if (type == PaddingType && !stream.IsBidirectional)
        {
            reader.Cancel(); // Section "Padding Streams": either side "MAY cancel a padding stream at any time".
        }
        else if (type == FetchStream.HeaderType && !stream.IsBidirectional)
        {
            ulong requestId = await reader.ReadFieldAsync().ConfigureAwait(false);
            if (!_missed.TryGetValue(requestId, out TaskCompletionSource<TransportReader?>? missed) || !missed.TrySetResult(reader))
            {
                reader.Cancel(); // It's too late, or nobody asked. In draft 23, a publisher that offers a track can send this anyway.
            }
        }
        else
        {
            throw new SessionException(stream.IsBidirectional ? SessionError.UnexpectedMessage : SessionError.InvalidStreamHeader, $"A stream starts with the unknown type 0x{type:x}.");
        }
    }

    private async Task ReadSubgroupAsync(TransportReader reader, ulong type, Task earlier)
    {
        SubgroupHeader header = await SubgroupHeader.ReadAsync(reader, type).ConfigureAwait(false);
        if (header.SubgroupId is null)
        {
            header = header with { SubgroupId = await reader.PeekNumberAsync().ConfigureAwait(false) }; // It's named after its first object, whose number comes next.
        }

        Subscription? subscription = await _subscriptions.FindAsync(header.TrackAlias, _options.ReorderingTimeout).ConfigureAwait(false);
        if (subscription?.Timeouts.IsLive == false)
        {
            // The network can change the order of the streams. On a live track, waiting for a lost packet would be worse than that.
            await earlier.ConfigureAwait(false);
        }

        if (subscription?.TryAdd(new SubgroupReader(reader, header, error => StopAsync(subscription, error), _options, dropped: subscription.Dropped)) != true)
        {
            reader.Cancel();
        }
    }

    /// <summary>Draft 18, section "Joining Fetches": asks for the older objects of a subscription's current group, and waits for them.</summary>
    private async Task FetchMissedAsync(Subscription subscription, ulong subscriptionId)
    {
        ulong fetchId = 0;
        var stream = new TaskCompletionSource<TransportReader?>(TaskCreationOptions.RunContinuationsAsynchronously);
        await Task.WhenAny(stream.Task, AskAsync()).ConfigureAwait(false); // The objects can come before the answer.
        await TakeMissedAsync(subscription, fetchId, stream).ConfigureAwait(false);

        async Task AskAsync()
        {
            try
            {
                await RequestAsync(
                    id =>
                    {
                        _missed[fetchId = id] = stream;
                        return new JoiningFetchMessage(id, subscriptionId, IsRelative: true, Start: 0, new()).Write;
                    },
                    FetchOkMessage.Type,
                    (request, _) => RunAsync(FinishAsync(request)),
                    subscription.Dropped).ConfigureAwait(false);
            }
            catch (Exception e) when (e is MoqtException or OperationCanceledException)
            {
                stream.TrySetResult(null); // The publisher doesn't have them, or there is no subscription any more.
            }
        }

        static async Task FinishAsync(RequestStream request)
        {
            try
            {
                if (await request.ReadAsync().ConfigureAwait(false) is ({ } type, _))
                {
                    throw RequestStream.Unexpected(type);
                }

                await request.SendAsync(endStream: true).ConfigureAwait(false);
            }
            catch (QuicException)
            {
                // The publisher has cut it off, so there's nothing to finish.
            }
        }
    }

    /// <summary>
    /// Waits for the older objects of a track, and gives them to its subscription, which has to do without them if their start is missing or they
    /// don't come in time.
    /// </summary>
    private async Task TakeMissedAsync(Subscription subscription, ulong requestId, TaskCompletionSource<TransportReader?> stream)
    {
        SubgroupReader? missed = null;
        try
        {
            await Task.WhenAny(stream.Task, _streamsTaken.Task, Task.Delay(_options.ReorderingTimeout, _options.Time)).ConfigureAwait(false);
            if (!stream.TrySetResult(null) && await stream.Task.ConfigureAwait(false) is { } reader)
            {
                if (!_connection.Draft.HasJoiningFetch) // Otherwise, it isn't a stream of the subscription.
                {
                    subscription.Count(reader.Ended);
                }

                var fetch = new FetchReader(reader, _connection.Draft);
                if (await fetch.HasStartAsync().ConfigureAwait(false))
                {
                    var header = new SubgroupHeader { GroupId = subscription.Answer.Parameters.LargestObject!.Value.Group };
                    missed = new(reader, header, error => StopAsync(subscription, error), _options, fetch, subscription.Dropped);
                }
                else
                {
                    reader.Cancel();
                }
            }
        }
        catch (QuicException)
        {
            // The publisher has cut it off.
        }
        finally
        {
            _missed.TryRemove(requestId, out _);
            subscription.AddMissed(missed);
        }
    }

    private async Task ReadDatagramsAsync()
    {
        await _peerSetup.Task.ConfigureAwait(false);
        await foreach (ReadOnlyMemory<byte> bytes in _connection.Datagrams.ReadAllAsync().ConfigureAwait(false))
        {
            if (ObjectDatagram.Read(bytes) is { } datagram)
            {
                _ = RunAsync(DeliverAsync(datagram)); // Some have to wait for the answer that names their alias, and the others don't.
            }
            else
            {
                _connection.Pool.Return(bytes);
            }
        }
    }

    private async Task DeliverAsync(ObjectDatagram datagram)
    {
        if (Interlocked.Increment(ref _datagramCount) > Math.Max(MaxEarlyDatagrams, _options.MaxWaitingDatagrams)
            || (await _subscriptions.FindAsync(datagram.TrackAlias, _options.ReorderingTimeout).ConfigureAwait(false))?.TryAdd(datagram) != true)
        {
            _connection.Pool.Return(datagram.Payload);
        }

        Interlocked.Decrement(ref _datagramCount);
    }

    private async Task ReadRequestAsync(RequestStream request, ulong type, ReadOnlyMemory<byte> body)
    {
        var reader = new MessageReader(body.Span);
        CheckRequestId(reader.ReadNumber());
        bool isSessionLevel = _connection.Draft.SkipToName(type, ref reader) && TrackName.IsSessionLevel(reader);
        try
        {
            if (_ownGoaway.Task.IsCompleted)
            {
                throw new RequestException(new(RequestError.GoingAway, "Ask in a new session."));
            }

            if (isSessionLevel)
            {
                throw new RequestException(new(RequestError.DoesNotExist, "There is no such track or namespace in this session."));
            }

            if (type == PublishMessage.Type)
            {
                TakeOffer(PublishMessage.Read(body.Span, _connection.Draft), request);
                return;
            }

            if (type == (ulong)RequestType.PublishNamespace && _options.IsForRelay)
            {
                TakeAnnouncement(NamespaceRequestMessage.Read(RequestType.PublishNamespace, body.Span, _connection.Draft).Namespace, request);
                return;
            }

            if (type == (ulong)RequestType.SubscribeNamespace && (_options.IsForRelay || _options.Namespaces is not null))
            {
                TakeSearch(NamespaceRequestMessage.Read(RequestType.SubscribeNamespace, body.Span, _connection.Draft).Namespace, request);
                return;
            }

            if (type == (ulong)RequestType.Fetch && _connection.Draft.HasJoiningFetch && JoiningFetchMessage.Read(body.Span, _connection.Draft) is { } join)
            {
                Publication joined = await _joins.FindAsync(join.SubscriptionId, _options.ReorderingTimeout).ConfigureAwait(false)
                    ?? throw new RequestException(new(RequestError.InvalidJoiningRequest, "There is no such subscription."));
                _ = RunAsync(joined.SendMissedAsync(joined.FindMissed(join), join, request));
                return;
            }

            if (type != SubscribeMessage.Type)
            {
                throw new RequestException(new(RequestError.NotSupported, "Only subscriptions and offers of a track are supported."));
            }

            var message = SubscribeMessage.Read(body.Span, _connection.Draft);
            message.Parameters.ThrowIfUnsupported();
            StartPublishing(message.Track, message);
            _joins.Expect(message.RequestId);
            _ = StopWhenCancelledAsync();
            if (!_requests.Writer.TryWrite(new(message, request, (parameters, properties, track) => AcceptAsync(message, request, parameters, properties, track), Stop)))
            {
                Stop();
                throw TooMany();
            }

            void Stop()
            {
                StopPublishing(message.Track, message);
                _joins.Remove(message.RequestId);
            }

            async Task StopWhenCancelledAsync()
            {
                await request.Ended.ConfigureAwait(false);
                Stop();
            }
        }
        catch (RequestException e)
        {
            await request.SendAsync(e.Answer.Write, endStream: true).ConfigureAwait(false);
        }
        catch (MalformedTrackException e) // Section "Malformed Tracks": a bad property in the request itself, read before the offer is handled.
        {
            await request.SendAsync(new RequestErrorMessage(RequestError.InternalError, e.Message).Write, endStream: true).ConfigureAwait(false);
        }
    }

    /// <summary>Drafts 18 and 22, section "SUBSCRIBE_NAMESPACE": fails with a <see cref="RequestException"/> if one of the prefixes is a part of the other.</summary>
    private void AddPrefix(TrackName prefix)
    {
        lock (_askedPrefixes)
        {
            if (_connection.Draft.ForbidsNamespaceOverlap && _askedPrefixes.Exists(other => other.IsIn(prefix) || prefix.IsIn(other)))
            {
                throw new RequestException(new(RequestError.PrefixOverlap, "The session has asked for some of these namespaces already."));
            }

            _askedPrefixes.Add(prefix);
        }
    }

    private void TakeSearch(TrackName prefix, RequestStream request)
    {
        AddPrefix(prefix);
        _ = RemovePrefixAsync();
        if (!_options.IsForRelay)
        {
            Accept(_options.Namespaces!, isVisible: null);
        }
        else if (!_searches.Writer.TryWrite(new(prefix, request, Accept)))
        {
            throw TooMany();
        }

        void Accept(PublishedNamespaces namespaces, Func<TrackName, bool>? isVisible) =>
            _ = RunAsync(new NamespaceSubscription(request, prefix, namespaces, isVisible, _connection.Draft).RunAsync(CheckRequestId));

        async Task RemovePrefixAsync()
        {
            await request.Ended.ConfigureAwait(false);
            lock (_askedPrefixes)
            {
                _askedPrefixes.Remove(prefix);
            }
        }
    }

    private void TakeAnnouncement(TrackName name, RequestStream request)
    {
        var announcement = new AnnounceRequest(name, request, _connection.Draft);
        if (!_announcements.Writer.TryWrite(announcement))
        {
            throw TooMany();
        }

        _ = RunAsync(announcement.ReadAsync(CheckRequestId));
    }

    /// <summary>Draft 23, section "Joining an Ongoing Track": "has StartGroup=1, which fills the current Group from its start".</summary>
    private static MessageParameters CurrentGroup => new() { Filter = new(LocationFilterType.RelativeStart, new(1, 0)) };

    /// <summary>Hands an offer to the application. The track's objects can already come in while that thinks about it.</summary>
    private void TakeOffer(PublishMessage message, RequestStream request)
    {
        if (!_options.AcceptsOffers && !_options.IsForRelay)
        {
            throw new RequestException(new(RequestError.Uninterested, "This side doesn't take offers."));
        }

        if (new MessageReader(message.Properties).SkipProperties())
        {
            throw new RequestException(new(RequestError.UnsupportedExtension, "The track has an unknown mandatory property."));
        }

        if (Interlocked.Increment(ref _offerCount) > _options.MaxPendingRequests) // Counted first, because several can come at once.
        {
            Interlocked.Decrement(ref _offerCount);
            throw TooMany();
        }

        var answer = new SubscribeOkMessage(message.TrackAlias, message.Parameters, message.Properties);
        var subscription = new Subscription(request, message.Track, answer, _connection.Draft, NextRequestId, message.Parameters, _connection.Pool, _options);
        try
        {
            _subscriptions.Add(subscription);
        }
        catch (MoqtException e) when (e is not SessionException)
        {
            Interlocked.Decrement(ref _offerCount);
            RequestError error = _connection.Draft.HasOneSubscriptionPerTrack ? RequestError.DuplicateSubscription : RequestError.InternalError;
            throw new RequestException(new(error, e.Message));
        }

        _offers.Writer.TryWrite(new(message, _connection.Draft, AnswerAsync, wishes => JoinAsync(subscription, message.RequestId, wishes)));

        async Task<Subscription> AnswerAsync(Action<MessageWriter> write, bool isAccepted)
        {
            if (isAccepted)
            {
                await _subscriptions.CancelRequestsAsync(message.Track).ConfigureAwait(false);
            }

            await request.SendAsync(write, endStream: !isAccepted).ConfigureAwait(false);
            if (!isAccepted)
            {
                subscription.Drop();
            }

            _ = RunAsync(RunSubscriptionAsync(subscription, CheckRequestId));
            return subscription;
        }
    }

    /// <summary>Asks for the older objects of the current group of a track that was offered and accepted.</summary>
    /// <param name="subscription">What gets them.</param>
    /// <param name="offerId">The request ID of the offer.</param>
    /// <param name="wishes">What else the publisher hasn't heard yet.</param>
    private async Task JoinAsync(Subscription subscription, ulong offerId, MessageParameters wishes)
    {
        if (_connection.Draft.HasJoiningFetch)
        {
            _ = RunAsync(FetchMissedAsync(subscription, offerId));
            return;
        }

        // Draft 23, section "Parameters on SUBSCRIBE_TRACKS": "in a REQUEST_UPDATE following PUBLISH_OK".
        wishes.Fill = CurrentGroup;
        var stream = new TaskCompletionSource<TransportReader?>(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await subscription.UpdateAsync(wishes, id =>
            {
                _missed[id] = stream;
                _ = RunAsync(TakeMissedAsync(subscription, id, stream));
            }).ConfigureAwait(false);
        }
        catch (MoqtException)
        {
            stream.TrySetResult(null);
            throw;
        }
    }

    private async Task<Publication> AcceptAsync(SubscribeMessage message, RequestStream request, MessageParameters parameters, byte[] properties, PublishedTrack? track)
    {
        ulong alias = Interlocked.Increment(ref _lastAlias);
        var answer = new SubscribeOkMessage(alias, parameters, properties);
        await request.SendAsync(writer => answer.Write(writer, _connection.Draft)).ConfigureAwait(false);
        return StartPublication(message.RequestId, request, alias, message.Parameters, parameters.LargestObject, properties, track, () => StopPublishing(message.Track, message));
    }

    private Publication StartPublication(
        ulong requestId, RequestStream request, ulong alias, MessageParameters wishes, Location? largest, byte[] properties, PublishedTrack? track, Action onOver)
    {
        var publication = new Publication(_connection, request, alias, wishes, largest, properties, _options.Time, track);
        _joins.Add(requestId, publication);
        publication.Over.Register(() =>
        {
            _joins.Remove(requestId);
            onOver();
        });
        _ = RunAsync(RunPublicationAsync(publication, requestId));
        return publication;
    }

    private async Task RunPublicationAsync(Publication publication, ulong requestId)
    {
        try
        {
            await (_publications[publication] = publication.RunAsync(CheckRequestId, requestId)).ConfigureAwait(false);
        }
        finally
        {
            _publications.TryRemove(publication, out _);
        }
    }

    /// <summary>Makes sure that this side sends a track only once, if the draft says so. Fails with a <see cref="RequestException"/> otherwise.</summary>
    private void StartPublishing(TrackName track, object claim)
    {
        if (_connection.Draft.HasOneSubscriptionPerTrack && !_published.TryAdd(track, claim))
        {
            throw new RequestException(new(RequestError.DuplicateSubscription, "There is a subscription to this track already."));
        }
    }

    /// <summary>Another subscription can have the track, unless one does by now.</summary>
    private void StopPublishing(TrackName track, object claim) => _published.TryRemove(new(track, claim));

    /// <summary>Section "Request ID": the other side counts up in twos, but its streams can overtake each other.</summary>
    private void CheckRequestId(ulong id)
    {
        lock (_earlyRequestIds)
        {
            if (id % 2 != _nextPeerRequestId % 2 || id < _nextPeerRequestId || !_earlyRequestIds.Add(id))
            {
                throw new SessionException(SessionError.InvalidRequestId, $"The request ID {id} is wrong or was used before.");
            }

            _afterPeerRequests = Math.Max(_afterPeerRequests, id + 2);
            if (_earlyRequestIds.Count > _options.MaxWaitingStreams)
            {
                _nextPeerRequestId = _earlyRequestIds.Min(); // The ones before it were cancelled too soon to be seen.
            }

            while (_earlyRequestIds.Remove(_nextPeerRequestId))
            {
                _nextPeerRequestId += 2;
            }
        }
    }

    private Task StopAsync(Subscription subscription, Exception error)
    {
        subscription.IsMalformed |= error is MalformedTrackException;
        subscription.Cancel();
        return error is SessionException ? EndAsync(error) : Task.CompletedTask;
    }

    private async Task ReadControlStreamAsync(TransportReader reader)
    {
        try
        {
            OnSetup(SetupMessage.Read((await reader.ReadBodyAsync().ConfigureAwait(false)).Span));
            while (await reader.ReadNumberAsync().ConfigureAwait(false) is { } type)
            {
                if (type != GoawayMessage.Type || !_goaway.TrySetResult(GoawayMessage.Read(
                    (await reader.ReadBodyAsync().ConfigureAwait(false)).Span, _isServer, _connection.Draft.HasRequestIdInGoaway)))
                {
                    throw new SessionException(SessionError.UnexpectedMessage, $"The control stream has a message of the type 0x{type:x}, which can't be there.");
                }
            }
        }
        catch (QuicException)
        {
            // Reset, which is as bad as ending it.
        }

        throw new SessionException(SessionError.ClosedControlStream, "The other side closed its control stream.");
    }

    private void OnSetup(SetupMessage setup)
    {
        bool isAllowed = _isServer && _connection.RequestedAddress is null;
        if (!isAllowed && setup.Authority is not null)
        {
            throw new SessionException(SessionError.InvalidAuthority, "The other side sent an authority, which only a client over plain QUIC can do.");
        }

        if (!isAllowed && setup.Path is not null)
        {
            throw new SessionException(SessionError.InvalidPath, "The other side sent a path, which only a client over plain QUIC can do.");
        }

        if (isAllowed)
        {
            RequestedAddress = setup.ReadAddress();
        }

        if (!_peerSetup.TrySetResult(setup))
        {
            throw new SessionException(SessionError.UnexpectedMessage, "The other side opened a second control stream.");
        }
    }
}
