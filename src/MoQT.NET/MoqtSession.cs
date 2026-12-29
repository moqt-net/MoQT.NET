using System.Collections.Concurrent;
using System.Text;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>A connection to another side that speaks MoQT, like a relay. Dispose of it to end it.</summary>
/// <remarks>Drafts 18 and 22, section "Session initialization": each side opens a control stream, which starts with its setup message.</remarks>
public sealed class MoqtSession : IAsyncDisposable
{
    /// <summary>
    /// How many streams, datagrams, requests or offers can wait here for something. It's a limit of this library, and more than the other side can have
    /// open at once. A stream that was reset makes room for another one over there, though it can still wait here.
    /// </summary>
    internal const int MaxWaiting = 1000;

    /// <summary>How long both sides have to start a session, from the first packet on. The drafts leave it to us.</summary>
    internal static readonly TimeSpan StartLimit = TimeSpan.FromSeconds(10);

    private const int DefaultPort = 443; // Section "MOQT URI Scheme"
    private const ulong PaddingType = 0x132B3E28;
    private const int MaxEarlyRequests = 1000;

    private static readonly TimeSpan s_retryInterval = TimeSpan.FromSeconds(1); // After too many requests. The drafts leave it to us.

    private readonly ITransportConnection _connection;
    private readonly SubscriptionTable _subscriptions;
    private readonly Channel<SubscribeRequest> _requests = Channel.CreateBounded<SubscribeRequest>(MaxWaiting);
    private readonly Channel<PublishRequest> _offers = Channel.CreateUnbounded<PublishRequest>(); // Offers are counted until they're over.
    private readonly HashSet<ulong> _earlyRequestIds = [];
    private readonly ConcurrentDictionary<TrackName, object> _published = new(); // With whatever claimed the track.
    private readonly ConcurrentDictionary<Publication, Task> _publications = new(); // Each until both sides have ended it.
    private readonly bool _isServer;
    private readonly bool _acceptsOffers;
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

    private MoqtSession(ITransportConnection connection, bool isServer, bool acceptsOffers)
    {
        _connection = connection;
        _isServer = isServer;
        _acceptsOffers = acceptsOffers;
        _subscriptions = new(connection.Draft.HasOneSubscriptionPerTrack);
        (_nextRequestId, _nextPeerRequestId) = isServer ? (1ul, 0ul) : (0ul, 1ul); // Section "Request ID"
        _afterPeerRequests = _nextPeerRequestId;
        GoingAway = WaitForGoawayAsync();
    }

    /// <summary>The draft that both sides use.</summary>
    public MoqtDraft Draft => _connection.Draft;

    /// <summary>The setup message from the other side.</summary>
    internal SetupMessage PeerSetup => _peerSetup.Task.Result;

    /// <summary>Completes when the session has ended, with the reason. It never fails.</summary>
    /// <remarks>
    /// If <see cref="MoqtException.ErrorCode"/> is 0, one of the sides ended the session on purpose, for example by disposing of it.
    /// Any other code is an error, and without a code the connection was lost.
    /// </remarks>
    public Task<MoqtException> Closed => _closed.Task;

    /// <summary>
    /// Completes if the other side asks for a new session, with the address of its server. Null means that it stays the same, or can't be used.
    /// What's going on in this one can still be finished, but new requests fail. Dispose of it when you've moved, because the other side may not wait for long.
    /// </summary>
    /// <remarks>Without such a goodbye, this never completes. So wait for <see cref="Closed"/> as well.</remarks>
    public Task<Uri?> GoingAway { get; }

    internal Task<GoawayMessage> Goaway => _goaway.Task;

    /// <summary>How long to wait for a message that streams of objects have overtaken, or for streams that a message has.</summary>
    internal TimeSpan ReorderingLimit { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>How long disposing of the session waits for subscribers that don't say whether they have the end of a track.</summary>
    internal TimeSpan ClosingLimit { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Connects to a relay or another server.</summary>
    /// <param name="server">Its address, like moqt://relay.example.com/app. The port is 443 if there is none.</param>
    /// <param name="options">How to connect, if the defaults don't fit.</param>
    /// <param name="cancellationToken">Gives up on connecting. That also happens by itself after 10 seconds.</param>
    /// <exception cref="MoqtException">There is no answer, or no draft that both sides know, or MsQuic isn't installed.</exception>
    public static async Task<MoqtSession> ConnectAsync(Uri server, MoqtOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(server);
        options ??= new();
        ThrowIfNoServer(server, nameof(server));
        ArgumentOutOfRangeException.ThrowIfZero(options.Drafts.Count, nameof(options));
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(StartLimit);
        try
        {
            QuicConnection connection = await QuicConnection.ConnectAsync(
                server.IdnHost, (ushort)(server.Port < 0 ? DefaultPort : server.Port), [.. options.Drafts], options.TrustedCertificateFile, limit.Token).ConfigureAwait(false);
            return await StartAsync(connection, isServer: false, SetupMessage.For(server), limit.Token, options.AcceptsOffers).ConfigureAwait(false);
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
    /// <param name="acceptsOffers">Whether the application reads the tracks that the other side offers.</param>
    internal static async Task<MoqtSession> StartAsync(
        ITransportConnection connection, bool isServer, SetupMessage setup, CancellationToken cancellationToken, bool acceptsOffers = true)
    {
        var session = new MoqtSession(connection, isServer, acceptsOffers);
        var writer = new MessageWriter();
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
    /// If tracks have ended, this first waits until their subscribers have all of them, but for 5 seconds at most.
    /// A subscriber whose application reads more slowly than that can lose the end of a track.
    /// </summary>
    /// <remarks>
    /// Draft 22, section "Graceful Request Stream Closure": after PUBLISH_DONE, the subscriber "SHOULD then send a FIN".
    /// Before that, closing the connection could drop what its transport has acknowledged but not handed on.
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        IEnumerable<Task> ending = _publications.Where(one => one.Key.HasEnded).Select(one => one.Value);
        await Task.WhenAll(ending).WaitAsync(ClosingLimit).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await CloseAsync().ConfigureAwait(false);
    }

    internal async Task CloseAsync() => await EndAsync(new QuicException("The session was closed.", errorCode: 0) { IsLocal = true }).ConfigureAwait(false);

    /// <summary>
    /// Asks the other side to move to a new session, for example before a server restarts. Its new requests are turned down from here on.
    /// Completes when it has closed this session, or closes it when the time is up. To close it any earlier, dispose of it.
    /// </summary>
    /// <remarks>Drafts 18 and 22, section "GOAWAY".</remarks>
    /// <param name="timeout">How long the other side has, or null for as long as it needs.</param>
    /// <param name="newServer">Where the new session is, like moqt://relay.example.com/app, or null if that's where this one is. Only a server can name one.</param>
    /// <exception cref="InvalidOperationException">The other side was asked before.</exception>
    public async Task GoAwayAsync(TimeSpan? timeout = null, Uri? newServer = null)
    {
        TimeSpan limit = timeout ?? TimeSpan.FromMilliseconds(int.MaxValue);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit.TotalMilliseconds, 1, nameof(timeout));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit.TotalMilliseconds, int.MaxValue, nameof(timeout));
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
            await Closed.WaitAsync(timeout ?? Timeout.InfiniteTimeSpan).ConfigureAwait(false);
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
        _acceptsOffers ? _offers.Reader.ReadAllAsync(cancellationToken) : throw new InvalidOperationException("This session was started without AcceptsOffers.");

    /// <summary>Asks the other side for a track.</summary>
    /// <param name="track">The track's name.</param>
    /// <param name="delivery">What happens to the track's data when this side is slow. Without this, everything arrives.</param>
    /// <param name="cancellationToken">Gives up on an answer.</param>
    /// <exception cref="RequestException">The other side doesn't have the track, or doesn't allow it.</exception>
    /// <exception cref="MoqtException">The session has ended.</exception>
    public async Task<SubscribedTrack> SubscribeAsync(TrackName track, Delivery? delivery = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(track);
        return new(await RequestTrackAsync(track, (delivery ?? Delivery.Complete).ToParameters(), cancellationToken).ConfigureAwait(false));
    }

    /// <summary>Asks the other side for a track. Fails with a <see cref="RequestException"/> if it says no.</summary>
    internal async Task<Subscription> RequestTrackAsync(TrackName track, MessageParameters parameters, CancellationToken cancellationToken)
    {
        using var giveUp = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _subscriptions.StartRequest(track, giveUp);
        try
        {
            return await RequestAsync(
                id => new SubscribeMessage(id, track, parameters).Write, SubscribeOkMessage.Type, Start, giveUp.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            cancellationToken.ThrowIfCancellationRequested();
            throw new RequestException(new(RequestError.DuplicateSubscription, "The other side offered the track, and that was accepted."));
        }
        finally
        {
            _subscriptions.EndRequest(giveUp);
        }

        Subscription Start(RequestStream request, ReadOnlyMemory<byte> body)
        {
            var subscription = new Subscription(request, track, SubscribeOkMessage.Read(body.Span, _connection.Draft), _connection.Draft, NextRequestId, parameters, _connection.Pool);
            if (new MessageReader(subscription.Answer.Properties).SkipProperties())
            {
                // Section "Mandatory Track Properties"
                throw new MoqtException("The track has a mandatory property that this library doesn't know.");
            }

            _subscriptions.Add(subscription);
            _ = RunAsync(RunSubscriptionAsync(subscription, checkRequestId: null));
            return subscription;
        }
    }

    /// <summary>Offers a track to the other side, which gets it from here on if it agrees. The same track can go to other sessions too.</summary>
    /// <param name="track">The track. It goes on when this session ends.</param>
    /// <param name="cancellationToken">Gives up on an answer.</param>
    /// <exception cref="RequestException">The other side doesn't want the track, or its answer has held up the track for 10 seconds.</exception>
    /// <exception cref="MoqtException">The session has ended.</exception>
    public async Task PublishAsync(PublishedTrack track, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(track);
        await track.AddSubscriberAsync(
            (largest, properties, withdrawn) => PublishAsync(track.Name, new() { LargestObject = largest }, properties, withdrawn), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Offers a track to the other side. Fails with a <see cref="RequestException"/> if it says no.</summary>
    /// <param name="track">The track.</param>
    /// <param name="parameters">How the subscription starts out, unless the draft leaves that to the answer, and the largest object that the track has had.</param>
    /// <param name="properties">The track's own properties, as keys and values.</param>
    /// <param name="cancellationToken">Gives up on an answer.</param>
    internal async Task<Publication> PublishAsync(TrackName track, MessageParameters parameters, byte[] properties, CancellationToken cancellationToken)
    {
        ulong alias = Interlocked.Increment(ref _lastAlias);
        object claim = new();
        StartPublishing(track, claim);
        try
        {
            return await RequestAsync(
                id => new PublishMessage(id, track, alias, parameters, properties).Write, RequestOkMessage.Type, Start, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            StopPublishing(track, claim);
            throw;
        }

        Publication Start(RequestStream request, ReadOnlyMemory<byte> body)
        {
            MessageParameters answer = RequestOkMessage.Read(body.Span, _connection.Draft, ParameterScope.PublishOk).Parameters;
            return StartPublication(request, alias, _connection.Draft.ChooseWishes(parameters, answer), parameters.LargestObject, properties, () => StopPublishing(track, claim));
        }
    }

    private static bool IsServer(Uri uri) => uri.IsAbsoluteUri && uri.Scheme == "moqt" && uri.Host != "";

    private static void ThrowIfNoServer(Uri uri, string name)
    {
        if (!IsServer(uri))
        {
            throw new ArgumentException("The address isn't like moqt://relay.example.com/app.", name);
        }
    }

    private static RequestException TooMany() =>
        new(new(RequestError.ExcessiveLoad, "Too many requests are waiting.", s_retryInterval));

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
        var request = new RequestStream(stream, _isServer);
        using CancellationTokenRegistration giveUp = cancellationToken.UnsafeRegister(static request => ((RequestStream)request!).Cancel(), request);
        try
        {
            await request.SendAsync(writer => write(NextRequestId())(writer, _connection.Draft)).ConfigureAwait(false);
            (ulong? type, ReadOnlyMemory<byte> body) = await request.ReadAsync().ConfigureAwait(false);
            if (type is null or RequestErrorMessage.Type)
            {
                RequestErrorMessage error = type is null
                    ? new(RequestError.InternalError, "There was no answer.")
                    : RequestErrorMessage.Read(body.Span, _isServer);
                await request.SendAsync(endStream: true).ConfigureAwait(false);
                throw new RequestException(error);
            }

            return start(request, type == answerType ? body : throw RequestStream.Unexpected(type));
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
        await subscription.RunAsync(ReorderingLimit, checkRequestId, _streamsTaken.Task).ConfigureAwait(false);
        _subscriptions.Remove(subscription);
        if (checkRequestId is not null)
        {
            Interlocked.Decrement(ref _offerCount);
        }
    }

    private async Task EndAsync(Exception error)
    {
        MoqtException cause = error is SessionException or QuicException
            ? (MoqtException)error
            : new SessionException(SessionError.InternalError, $"A fault of this library: {error.Message}", error);
        Interlocked.CompareExchange(ref _error, cause, null); // The first error is the cause of any others.
        SessionError code = (cause as SessionException)?.Error ?? SessionError.NoError;
        QuicException reason = await _connection.CloseAsync((ulong)code).ConfigureAwait(false);
        _closed.TrySetResult(reason.IsLocal ? _error : reason);
        _requests.Writer.TryComplete();
        _offers.Writer.TryComplete();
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
        throw new SessionException(SessionError.ProtocolViolation, "The other side stopped reading the control stream.");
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
        await handedOn.WaitAsync(ReorderingLimit).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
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
            if (_streamCount - 1 <= MaxWaiting)
            {
                await ReadStreamAsync(stream, new TransportReader(stream), earlier, handedOn).ConfigureAwait(false);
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
            await ReadRequestAsync(new RequestStream(stream, _isServer, reader), request, await reader.ReadBodyAsync().ConfigureAwait(false)).ConfigureAwait(false);
        }
        else if (type == PaddingType && !stream.IsBidirectional)
        {
            reader.Cancel(); // Section "Padding Streams": either side "MAY cancel a padding stream at any time".
        }
        else
        {
            throw new SessionException(SessionError.ProtocolViolation, $"A stream starts with the unknown type 0x{type:x}.");
        }
    }

    private async Task ReadSubgroupAsync(TransportReader reader, ulong type, Task earlier)
    {
        SubgroupHeader header = await SubgroupHeader.ReadAsync(reader, type).ConfigureAwait(false);
        Subscription? subscription = await _subscriptions.FindAsync(header.TrackAlias, ReorderingLimit).ConfigureAwait(false);
        if (subscription?.Timeouts.IsLive == false)
        {
            // The network can change the order of the streams. On a live track, waiting for a lost packet would be worse than that.
            await earlier.ConfigureAwait(false);
        }

        if (subscription?.TryAdd(new SubgroupReader(reader, header, error => StopAsync(subscription, error), subscription.Dropped)) != true)
        {
            reader.Cancel();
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
        if (Interlocked.Increment(ref _datagramCount) > MaxWaiting
            || (await _subscriptions.FindAsync(datagram.TrackAlias, ReorderingLimit).ConfigureAwait(false))?.TryAdd(datagram) != true)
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

            if (type != SubscribeMessage.Type)
            {
                throw new RequestException(new(RequestError.NotSupported, "Only subscriptions and offers of a track are supported."));
            }

            var message = SubscribeMessage.Read(body.Span, _connection.Draft);
            message.Parameters.ThrowIfUnsupported();
            StartPublishing(message.Track, message);
            _ = StopWhenCancelledAsync();
            if (!_requests.Writer.TryWrite(new(message, request, (parameters, properties) => AcceptAsync(message, request, parameters, properties), Stop)))
            {
                Stop();
                throw TooMany();
            }

            void Stop() => StopPublishing(message.Track, message);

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
    }

    /// <summary>Hands an offer to the application. The track's objects can already come in while that thinks about it.</summary>
    private void TakeOffer(PublishMessage message, RequestStream request)
    {
        if (!_acceptsOffers)
        {
            throw new RequestException(new(RequestError.Uninterested, "This side doesn't take offers."));
        }

        if (new MessageReader(message.Properties).SkipProperties())
        {
            throw new RequestException(new(RequestError.UnsupportedExtension, "The track has an unknown mandatory property."));
        }

        if (_offerCount >= MaxWaiting)
        {
            throw TooMany();
        }

        var answer = new SubscribeOkMessage(message.TrackAlias, message.Parameters, message.Properties);
        var subscription = new Subscription(request, message.Track, answer, _connection.Draft, NextRequestId, message.Parameters, _connection.Pool);
        try
        {
            _subscriptions.Add(subscription);
        }
        catch (MoqtException e) when (e is not SessionException)
        {
            RequestError error = _connection.Draft.HasOneSubscriptionPerTrack ? RequestError.DuplicateSubscription : RequestError.InternalError;
            throw new RequestException(new(error, e.Message));
        }

        Interlocked.Increment(ref _offerCount);
        _offers.Writer.TryWrite(new(message, _connection.Draft, AnswerAsync));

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

    private async Task<Publication> AcceptAsync(SubscribeMessage message, RequestStream request, MessageParameters parameters, byte[] properties)
    {
        ulong alias = Interlocked.Increment(ref _lastAlias);
        var answer = new SubscribeOkMessage(alias, parameters, properties);
        await request.SendAsync(writer => answer.Write(writer, _connection.Draft)).ConfigureAwait(false);
        Publication publication = StartPublication(request, alias, message.Parameters, parameters.LargestObject, properties, () => StopPublishing(message.Track, message));
        _ = publication.RefuseFillAsync(message.RequestId, message.Parameters);
        return publication;
    }

    private Publication StartPublication(
        RequestStream request, ulong alias, MessageParameters wishes, Location? largest, byte[] properties, Action onOver)
    {
        var publication = new Publication(_connection, request, alias, wishes, largest, properties);
        publication.Over.UnsafeRegister(static onOver => ((Action)onOver!)(), onOver);
        _ = RunAsync(RunPublicationAsync(publication));
        return publication;
    }

    private async Task RunPublicationAsync(Publication publication)
    {
        try
        {
            await (_publications[publication] = publication.RunAsync(CheckRequestId)).ConfigureAwait(false);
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
            if (_earlyRequestIds.Count > MaxEarlyRequests)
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
                    throw new SessionException(SessionError.ProtocolViolation, $"The control stream has a message of the type 0x{type:x}, which can't be there.");
                }
            }
        }
        catch (QuicException)
        {
            // Reset, which is as bad as ending it.
        }

        throw new SessionException(SessionError.ProtocolViolation, "The other side closed its control stream.");
    }

    private void OnSetup(SetupMessage setup)
    {
        if (!_isServer && setup.Authority is not null)
        {
            throw new SessionException(SessionError.InvalidAuthority, "The server sent an authority.");
        }

        if (!_isServer && setup.Path is not null)
        {
            throw new SessionException(SessionError.InvalidPath, "The server sent a path.");
        }

        if (_isServer)
        {
            setup.ThrowIfMalformed();
        }

        if (!_peerSetup.TrySetResult(setup))
        {
            throw new SessionException(SessionError.ProtocolViolation, "The other side opened a second control stream.");
        }
    }
}
