using System.Net;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading.Channels;
using MoQT.NET.WebTransport;

namespace MoQT.NET.Quic;

/// <summary>A QUIC connection. MsQuic reports everything through <see cref="OnEvent"/>, one event at a time.</summary>
internal sealed class QuicConnection : ITransportConnection, IAsyncDisposable
{
    private const int SmallestPath = 1150; // What a datagram can hold in a packet of 1200 bytes, which every path has room for.

    private readonly TaskCompletionSource _connected = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<QuicException> _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Channel<QuicStream> _streams = Channel.CreateUnbounded<QuicStream>(); // MsQuic limits how many there can be.
    private readonly Channel<ReadOnlyMemory<byte>> _datagrams;
    private readonly DatagramBacklog _backlog;
    private readonly Lock _handleLock = new();
    private readonly GCHandle _self;
    private readonly int _maxUnreadPerStream;
    private TrustedCertificates? _trusted; // Until the server's certificate has passed the check.
    private string _host = "";
    private nint _handle;
    private QuicException? _closeReason;
    private int _readers; // How many threads read the statistics now. The last one closes the handle if the connection has ended meanwhile.
    private MoqtStatistics? _lastStatistics;

    private unsafe QuicConnection(nint accepted, MoqtOptions options)
    {
        _maxUnreadPerStream = options.MaxUnreadBytesPerStream;
        _backlog = new(options.MaxWaitingDatagrams);
        Pool = new(options.MaxWaitingDatagrams);
        _datagrams = Channel.CreateBounded<ReadOnlyMemory<byte>>(
            new BoundedChannelOptions(options.MaxWaitingDatagrams) { FullMode = BoundedChannelFullMode.DropOldest }, itemDropped: Pool.Return);
        _self = GCHandle.Alloc(this);
        delegate* unmanaged<nint, nint, MsQuic.ConnectionEvent*, int> handler = &OnEvent;
        nint context = GCHandle.ToIntPtr(_self);
        if (accepted != 0)
        {
            _handle = accepted;
            MsQuic.Api->SetCallbackHandler(accepted, handler, context);
            return;
        }

        nint handle;
        int status = MsQuic.Api->ConnectionOpen(MsQuic.Registration, handler, context, &handle);
        if (MsQuic.Failed(status))
        {
            _self.Free();
            MsQuic.ThrowIfFailed(status, "Opening a QUIC connection");
        }

        _handle = handle;
    }

    /// <summary>Completes when both sides can send, or fails if they never can.</summary>
    public Task Connected => _connected.Task;

    /// <summary>The draft both sides agreed on. There is none yet if <see cref="IsHttp"/>.</summary>
    public MoqtDraft Draft { get; private set; } = null!; // Set before it's connected.

    /// <summary>Whether the client speaks HTTP/3, as browsers do. Set before it's connected.</summary>
    public bool IsHttp { get; private set; }

    public IPAddress? RemoteAddress { get; private init; }

    /// <summary>How many bytes a datagram can hold now. It changes with the network path.</summary>
    public int MaxDatagramSize { get; private set; }

    /// <summary>The datagrams that have arrived. If too many wait, the oldest are dropped.</summary>
    public ChannelReader<ReadOnlyMemory<byte>> Datagrams => _datagrams.Reader;

    /// <summary>Where the memory of those datagrams comes from.</summary>
    public DatagramPool Pool { get; }

    /// <summary>Completes when the connection has ended, with the reason. It never fails.</summary>
    public Task<QuicException> Closed => _closed.Task;

    /// <param name="host">The server's name, which its certificate has to match.</param>
    /// <param name="port">The server's port.</param>
    /// <param name="options">The drafts to offer, whom to trust and the connection's limits.</param>
    /// <param name="cancellationToken">Gives up on connecting.</param>
    /// <param name="overHttp">Whether to offer HTTP/3 in place of the drafts.</param>
    public static async Task<QuicConnection> ConnectAsync(
        string host, ushort port, MoqtOptions options, CancellationToken cancellationToken, bool overHttp = false)
    {
        TrustedCertificates? trusted = options.TrustedCertificateFile is { } file ? new(file) : null;
        using var configuration = QuicConfiguration.ForClient(options, overHttp);
        var connection = new QuicConnection(accepted: 0, options) { _trusted = trusted, _host = host };
        try
        {
            connection.Start(host, port, configuration);
            await connection._connected.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>Takes over a connection from a listener.</summary>
    public static unsafe QuicConnection Accept(nint handle, QuicConfiguration configuration, MoqtOptions options, IPAddress address)
    {
        var connection = new QuicConnection(handle, options) { RemoteAddress = address };
        if (MsQuic.Failed(MsQuic.Api->ConnectionSetConfiguration(handle, configuration.Handle)))
        {
            connection.Shutdown(errorCode: 0);
        }

        return connection;
    }

    /// <summary>Opens a stream, waiting for as long as the other side has too many open already.</summary>
    /// <param name="bidirectional">Whether the other side can send on it too.</param>
    /// <param name="cancellationToken">Gives up on opening the stream.</param>
    /// <param name="priority">Streams with a higher priority send first.</param>
    public async Task<QuicStream> OpenStreamAsync(
        bool bidirectional, CancellationToken cancellationToken, ushort priority = QuicStream.DefaultPriority)
    {
        QuicStream? stream = null;
        try
        {
            lock (_handleLock)
            {
                stream = QuicStream.Open(_handle, bidirectional, priority, _maxUnreadPerStream);
            }

            await stream.Started.WaitAsync(cancellationToken).ConfigureAwait(false);
            return stream;
        }
        catch (OperationCanceledException)
        {
            stream?.Abort();
            throw;
        }
        catch (QuicException)
        {
            // The connection is ending or memory has run out. Closing it makes sure that there is a reason to wait for.
            throw await CloseAsync(errorCode: 0).ConfigureAwait(false);
        }
    }

    /// <summary>Waits for the other side to open a stream.</summary>
    public Task<QuicStream> AcceptStreamAsync(CancellationToken cancellationToken) => TakeAsync(_streams, cancellationToken);

    async Task<ITransportStream> ITransportConnection.OpenStreamAsync(bool bidirectional, ushort priority, CancellationToken cancellationToken) =>
        await OpenStreamAsync(bidirectional, cancellationToken, priority).ConfigureAwait(false);

    async Task<ITransportStream> ITransportConnection.AcceptStreamAsync(CancellationToken cancellationToken) =>
        await AcceptStreamAsync(cancellationToken).ConfigureAwait(false);

    /// <summary>Sends a copy of the bytes, which can get lost on the way. Returns false if it's clear by now that they won't arrive.</summary>
    /// <param name="bytes">At most <see cref="MaxDatagramSize"/> of them. Longer ones are dropped.</param>
    /// <param name="maxWait">If others have waited longer than this to be sent, these are dropped.</param>
    public unsafe bool TrySendDatagram(ReadOnlySpan<byte> bytes, TimeSpan maxWait)
    {
        lock (_handleLock)
        {
            if (bytes.Length > MaxDatagramSize || !_backlog.TryAdd(Environment.TickCount64, maxWait))
            {
                return false;
            }

            // MsQuic uses both the buffer and its bytes until it reports the datagram as sent or cancelled.
            var buffer = (MsQuic.Buffer*)NativeMemory.Alloc((nuint)(sizeof(MsQuic.Buffer) + bytes.Length));
            *buffer = new() { Length = (uint)bytes.Length, Data = (byte*)(buffer + 1) };
            bytes.CopyTo(new Span<byte>(buffer->Data, bytes.Length));
            bool isSending = !MsQuic.Failed(MsQuic.Api->DatagramSend(_handle, buffer, 1, 0, buffer));
            if (!isSending)
            {
                OnDatagramSent(buffer);
            }

            return isSending;
        }
    }

    public MoqtStatistics GetStatistics()
    {
        nint handle;
        lock (_handleLock)
        {
            if (_lastStatistics is not null)
            {
                return _lastStatistics;
            }

            handle = _handle;
            _readers++;
        }

        // Not under the lock: MsQuic answers on the connection's own thread, and that one takes the lock at the end.
        MoqtStatistics statistics = ReadStatistics(handle);
        lock (_handleLock)
        {
            _readers--;
            CloseUnusedHandle(handle);
            return _lastStatistics ?? statistics;
        }
    }

    /// <summary>Ends the connection and tells the other side why.</summary>
    public Task<QuicException> CloseAsync(ulong errorCode)
    {
        Shutdown(errorCode);
        return Closed;
    }

    public async ValueTask DisposeAsync() => await CloseAsync(errorCode: 0).ConfigureAwait(false);

    [UnmanagedCallersOnly]
    private static unsafe int OnEvent(nint handle, nint context, MsQuic.ConnectionEvent* e)
    {
        var self = (QuicConnection)GCHandle.FromIntPtr(context).Target!;
        switch (e->Type)
        {
            case MsQuic.ConnectionEvent.Connected:
                self.OnConnected(new ReadOnlySpan<byte>(e->ConnectedInfo.Alpn, e->ConnectedInfo.AlpnLength));
                break;
            case MsQuic.ConnectionEvent.ShutdownByTransport:
                self._closeReason ??= new QuicException($"The QUIC connection failed with MsQuic status 0x{e->TransportStatus:x}.");
                break;
            case MsQuic.ConnectionEvent.ShutdownByPeer:
                self._closeReason = new QuicException($"The other side closed the connection with code 0x{e->PeerErrorCode:x}.", e->PeerErrorCode);
                break;
            case MsQuic.ConnectionEvent.CertificateReceived:
                return self.Trusts(MsQuic.Buffer.ToSpan(e->Certificate), MsQuic.Buffer.ToSpan(e->OtherCertificates)) ? 0 : MsQuic.Refused;
            case MsQuic.ConnectionEvent.PeerStreamStarted:
                self._streams.Writer.TryWrite(QuicStream.Accept(handle, e->PeerStream, bidirectional: (e->PeerStreamFlags & MsQuic.UnidirectionalStream) == 0, self._maxUnreadPerStream));
                break;
            case MsQuic.ConnectionEvent.DatagramStateChanged:
                self.MaxDatagramSize = e->MaxDatagramSize;
                break;
            case MsQuic.ConnectionEvent.DatagramReceived:
                self._datagrams.Writer.TryWrite(self.Pool.Copy(MsQuic.Buffer.ToSpan(e->Datagram)));
                break;
            case MsQuic.ConnectionEvent.DatagramSendStateChanged when e->DatagramSendContext is not null:
                self.OnDatagramSent(e->DatagramSendContext);
                e->DatagramSendContext = null; // Later events for this datagram get this value.
                break;
            case MsQuic.ConnectionEvent.ShutdownComplete:
                self.OnShutdownComplete();
                break;
        }

        return 0;
    }

    private static unsafe MoqtStatistics ReadStatistics(nint handle)
    {
        MsQuic.Statistics all = default;
        uint size = (uint)sizeof(MsQuic.Statistics);
        _ = MsQuic.Api->GetParam(handle, MsQuic.ConnectionStatistics, &size, &all); // Can't fail with a handle that is open.
        return new(
            TimeSpan.FromMicroseconds(all.RoundTripMicroseconds),
            (long)all.BytesSent,
            (long)all.BytesReceived,
            (long)all.PacketsSent,
            (long)(all.PacketsSuspectedLost - all.PacketsWronglySuspected));
    }

    private unsafe void CloseUnusedHandle(nint handle)
    {
        if (_lastStatistics is not null && _readers == 0)
        {
            MsQuic.Api->ConnectionClose(handle);
        }
    }

    private async Task<T> TakeAsync<T>(Channel<T> waiting, CancellationToken cancellationToken)
    {
        try
        {
            return await waiting.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ChannelClosedException)
        {
            throw await Closed.ConfigureAwait(false);
        }
    }

    private unsafe void Start(string host, ushort port, QuicConfiguration configuration)
    {
        fixed (byte* name = Encoding.UTF8.GetBytes(host + '\0'))
        {
            lock (_handleLock)
            {
                MsQuic.ThrowIfFailed(MsQuic.Api->ConnectionStart(_handle, configuration.Handle, 0, name, port), "Connecting");
            }
        }
    }

    /// <summary>Checks the server's certificate. MsQuic owns the bytes, and they're only there during the event.</summary>
    private bool Trusts(ReadOnlySpan<byte> certificate, ReadOnlySpan<byte> others)
    {
        if (_trusted?.FindProblem(certificate, others, _host) is { } problem)
        {
            _closeReason = new QuicException($"The server's certificate isn't trusted. {problem}");
            return false;
        }

        _trusted = null;
        return true;
    }

    private void OnConnected(ReadOnlySpan<byte> alpn)
    {
        if (_trusted is not null)
        {
            _closeReason = new QuicException("The server has no certificate.");
            Shutdown(errorCode: 0);
            return;
        }

        IsHttp = alpn.SequenceEqual(HttpConnection.Alpn);
        Draft = MoqtDraft.FromAlpn(alpn)!;
        if (MaxDatagramSize == 0 && TakesDatagrams())
        {
            MaxDatagramSize = SmallestPath; // MsQuic only tells a server once it has found out more about the path.
        }

        if (MaxDatagramSize == 0)
        {
            // Drafts 18 and 22, section "Session establishment": both sides have to support the QUIC DATAGRAM extension.
            _closeReason = new QuicException("The other side doesn't take datagrams.");
            Shutdown(errorCode: 0);
            return;
        }

        _connected.TrySetResult();
    }

    private unsafe bool TakesDatagrams()
    {
        byte isEnabled = 0;
        uint length = sizeof(byte);
        return !MsQuic.Failed(MsQuic.Api->GetParam(_handle, MsQuic.ConnectionTakesDatagrams, &length, &isEnabled)) && isEnabled != 0;
    }

    private unsafe void OnDatagramSent(void* buffer)
    {
        NativeMemory.Free(buffer);
        _backlog.Remove();
    }

    private unsafe void Shutdown(ulong errorCode)
    {
        lock (_handleLock)
        {
            if (_handle != 0)
            {
                MsQuic.Api->ConnectionShutdown(_handle, 0, errorCode);
            }
        }
    }

    /// <summary>The last event, after which the handle can go. Taking the lock keeps other calls off it.</summary>
    private unsafe void OnShutdownComplete()
    {
        lock (_handleLock)
        {
            nint handle = _handle;
            _lastStatistics = ReadStatistics(handle);
            _handle = 0;
            CloseUnusedHandle(handle);
        }

        _self.Free();
        QuicException reason = _closeReason ?? new QuicException("The connection was closed.") { IsLocal = true };
        _connected.TrySetException(reason);
        _ = _connected.Task.Exception; // Seen, even if nobody is waiting to connect.
        _closed.TrySetResult(reason);
        _streams.Writer.Complete();
        _datagrams.Writer.Complete();
    }
}
