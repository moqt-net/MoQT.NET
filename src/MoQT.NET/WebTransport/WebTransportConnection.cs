using System.Buffers;
using System.Net;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET.WebTransport;

/// <summary>Carries a MoQT session over WebTransport, on an HTTP/3 connection of its own.</summary>
/// <remarks>WebTransport over HTTP/3, drafts 02 and 07. They don't differ in what's here.</remarks>
internal sealed class WebTransportConnection : ITransportConnection
{
    private readonly ITransportConnection _connection;
    private readonly HttpConnection _http;
    private readonly MoqtOptions _options;
    private readonly Channel<ITransportStream> _streams = Channel.CreateUnbounded<ITransportStream>(); // The connection limits how many there can be.
    private readonly TaskCompletionSource<ulong?> _sessionId = new(TaskCreationOptions.RunContinuationsAsynchronously); // Without a value if there won't be a session.
    private readonly TaskCompletionSource<QuicException> _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<bool> _goodbye = new(TaskCreationOptions.RunContinuationsAsynchronously); // Whether the other side could take it.
    private readonly Task _acceptingStreams;
    private bool _isClosing;
    private ITransportStream? _request;
    private Task _requestOver = Task.CompletedTask;
    private byte[] _datagramHeader = [];

    /// <param name="connection">The connection. Nobody else can accept its streams.</param>
    /// <param name="options">What the application chose.</param>
    /// <param name="answer">Gets each request with this connection, its stream and that one's ID. If it accepts one, it calls <see cref="Start"/>.</param>
    public WebTransportConnection(
        ITransportConnection connection, MoqtOptions options, Func<WebTransportConnection, ITransportStream, HttpRequestStream, ulong, Task> answer)
    {
        (_connection, _options) = (connection, options);
        _http = new(connection, options.MaxRequestHeadersSize, (stream, request, id) => answer(this, stream, request, id));
        _acceptingStreams = AcceptStreamsAsync();
    }

    /// <inheritdoc cref="HttpConnection.PeerSettings"/>
    public Task<IReadOnlyDictionary<HttpSetting, ulong>> PeerSettings => _http.PeerSettings;

    /// <summary>Completes when the session has ended, or can't start any more, with the reason. It never fails.</summary>
    public Task<QuicException> Closed => _closed.Task;

    public MoqtDraft Draft { get; private set; } = null!;

    public Uri? RequestedAddress { get; private set; }

    public string? Origin { get; private set; }

    public IPAddress? RemoteAddress => _connection.RemoteAddress;

    public int MaxDatagramSize => _connection.MaxDatagramSize - _datagramHeader.Length;

    public ChannelReader<ReadOnlyMemory<byte>> Datagrams { get; private set; } = null!;

    public DatagramPool Pool => _connection.Pool;

    /// <summary>Starts the session, which lasts as long as the stream of its request. Before this, only <see cref="PeerSettings"/> can be used.</summary>
    /// <param name="stream">That stream.</param>
    /// <param name="request">Reads it.</param>
    /// <param name="id">Its ID, which is the session's too.</param>
    /// <param name="draft">The draft that both sides agreed on.</param>
    /// <param name="wanted">What the client asked for. Null on its own side.</param>
    public void Start(ITransportStream stream, HttpRequestStream request, ulong id, MoqtDraft draft, WebTransportRequest? wanted = null)
    {
        (_request, Draft, RequestedAddress, Origin) = (stream, draft, wanted?.Address, wanted?.Origin);
        Datagrams = new WebTransportDatagrams(_connection.Datagrams, Pool, id);
        _datagramHeader = Write(id / 4);
        _requestOver = _http.RunAsync(WaitForEndAsync(request));
        _sessionId.TrySetResult(id);
    }

    public async Task<ITransportStream> OpenStreamAsync(bool bidirectional, ushort priority, CancellationToken cancellationToken)
    {
        try
        {
            ITransportStream stream = await _connection.OpenStreamAsync(bidirectional, priority, cancellationToken).ConfigureAwait(false);
            ulong type = bidirectional ? (ulong)HttpFrameType.WebTransportStream : (ulong)HttpStreamType.WebTransport;
            return new WebTransportStream(stream, Translate, header: [.. Write(type), .. Write(_sessionId.Task.Result!.Value)]);
        }
        catch (QuicException e)
        {
            throw Translate(e);
        }
    }

    /// <summary>A few of these streams turn out not to be the session's. They fail when they're read.</summary>
    public async Task<ITransportStream> AcceptStreamAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await _streams.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ChannelClosedException)
        {
            throw await _closed.Task.ConfigureAwait(false);
        }
    }

    public MoqtStatistics GetStatistics() => _connection.GetStatistics();

    public bool TrySendDatagram(ReadOnlySpan<byte> bytes, TimeSpan maxWait)
    {
        int length = _datagramHeader.Length + bytes.Length;
        byte[] buffer = ArrayPool<byte>.Shared.Rent(length);
        _datagramHeader.CopyTo(buffer, 0);
        bytes.CopyTo(buffer.AsSpan(_datagramHeader.Length));
        bool isSent = _connection.TrySendDatagram(buffer.AsSpan(0, length), maxWait);
        ArrayPool<byte>.Shared.Return(buffer);
        return isSent;
    }

    /// <summary>
    /// Ends the session. The WebTransport drafts, section "Session Termination": the other side can lose the reason if the connection ends too soon,
    /// so this waits for its answer. If the other side was ending it too, its reason is the one that counts.
    /// </summary>
    public async Task<QuicException> CloseAsync(ulong errorCode)
    {
        if (!Interlocked.Exchange(ref _isClosing, true))
        {
            if (_request is not null)
            {
                await SayGoodbyeAsync().WaitAsync(_options.CloseTimeout, _options.Time).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }

            _goodbye.TrySetResult(false);
            await _connection.CloseAsync((ulong)HttpError.NoError).ConfigureAwait(false);
        }

        await _acceptingStreams.ConfigureAwait(false); // Which lasts until the connection is closed.
        return await _closed.Task.ConfigureAwait(false);

        async Task SayGoodbyeAsync()
        {
            try
            {
                await _request.WriteAsync(HttpWriter.WriteClose((uint)errorCode, ""), endStream: true).ConfigureAwait(false);
                _goodbye.TrySetResult(true);
            }
            catch (QuicException)
            {
                _goodbye.TrySetResult(false); // The other side has ended the session. Its reason can still be on the way.
            }

            await _requestOver.ConfigureAwait(false);
        }
    }

    private static byte[] Write(ulong number)
    {
        byte[] bytes = new byte[HttpNumber.MaxLength];
        return bytes[..HttpNumber.Write(bytes, number)];
    }

    /// <summary>Says what an error of a stream means to the session. The codes of HTTP/3 itself mean nothing there.</summary>
    private QuicException Translate(QuicException error)
    {
        // If the other side ends the session, it's this side that ends the connection.
        QuicException? end = _closed.Task.IsCompleted && !_closed.Task.Result.IsLocal ? _closed.Task.Result : null;
        return new(error.Message, WebTransportError.FromHttp(error.ErrorCode) ?? end?.ErrorCode, error)
        {
            IsLocal = error.IsLocal && end is null,
            IsConnectionLost = error.IsConnectionLost || end is not null,
        };
    }

    /// <summary>The other side can answer before this side knows that it could take the goodbye, so this waits until that's clear.</summary>
    private async Task<bool> HasSaidGoodbyeAsync() => _isClosing && await _goodbye.Task.ConfigureAwait(false);

    /// <summary>Does nothing if the session has ended before.</summary>
    private void End(QuicException reason)
    {
        _closed.TrySetResult(reason);
        _streams.Writer.TryComplete();
        _sessionId.TrySetResult(null);
    }

    private async Task AcceptStreamsAsync()
    {
        try
        {
            ulong nextId = 0; // RFC 9000, section 2.1: the bidirectional streams that a client opens are multiples of 4.
            while (true)
            {
                ITransportStream stream = await _connection.AcceptStreamAsync(CancellationToken.None).ConfigureAwait(false);
                _streams.Writer.TryWrite(new WebTransportStream(stream, Translate, belongs: BelongsToSessionAsync(stream, nextId)));
                nextId += stream.IsBidirectional ? 4ul : 0;
            }
        }
        catch (QuicException e)
        {
            await _requestOver.ConfigureAwait(false); // The other side can have given a reason just before.

            // The session's code is unknown. MsQuic drops it if it arrives together with the connection's end, as it can from Firefox 162.
            End(new(_http.Error?.Message ?? e.Message, inner: e)
            {
                IsLocal = e.IsLocal || await HasSaidGoodbyeAsync().ConfigureAwait(false), // The other side can answer by closing the connection.
            });
        }
    }

    private async Task<bool> BelongsToSessionAsync(ITransportStream stream, ulong id)
    {
        bool belongs = false;
        await _http.RunAsync(CheckAsync()).ConfigureAwait(false);
        return belongs;

        async Task CheckAsync()
        {
            if (await _http.ReadSessionIdAsync(stream, id).ConfigureAwait(false) is { } sessionId)
            {
                belongs = sessionId == await _sessionId.Task.ConfigureAwait(false);
                if (!belongs)
                {
                    HttpConnection.Refuse(stream, HttpError.WebTransportStreamRejected);
                }
            }
        }
    }

    private async Task WaitForEndAsync(HttpRequestStream request)
    {
        try
        {
            (uint Code, string Reason)? close = await request.ReadCloseAsync().ConfigureAwait(false);
            if (close is null && await HasSaidGoodbyeAsync().ConfigureAwait(false))
            {
                return; // That's the answer.
            }

            (uint code, string text) = close ?? (0, "");
            End(new($"The other side ended the session with the code 0x{code:x}. {text}", code));
        }
        catch (QuicException e) when (e is { ErrorCode: not null, IsConnectionLost: false })
        {
            End(new("The other side cancelled the session.", inner: e));
        }

        await _connection.CloseAsync((ulong)HttpError.NoError).ConfigureAwait(false);
    }
}
