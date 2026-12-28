using System.Buffers.Binary;
using System.Net;
using System.Runtime.InteropServices;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Channels;

namespace MoQT.NET.Quic;

/// <summary>Listens for QUIC connections.</summary>
internal sealed class QuicListener : IAsyncDisposable
{
    private const int MaxWaiting = 128;

    private readonly Channel<QuicConnection> _connected = Channel.CreateBounded<QuicConnection>(MaxWaiting);
    private readonly GCHandle _self;
    private readonly QuicConfiguration _configuration;
    private readonly nint _handle;

    /// <param name="address">Where to listen. Port 0 picks a free one, and the IPv6 "any" address takes IPv4 too.</param>
    /// <param name="drafts">The drafts to accept.</param>
    /// <param name="certificate">The server's certificate, with its private key.</param>
    public unsafe QuicListener(IPEndPoint address, MoqtDraft[] drafts, X509Certificate2 certificate)
    {
        _configuration = QuicConfiguration.ForServer(drafts, certificate);
        _self = GCHandle.Alloc(this);
        try
        {
            nint handle;
            MsQuic.ThrowIfFailed(MsQuic.Api->ListenerOpen(MsQuic.Registration, &OnEvent, GCHandle.ToIntPtr(_self), &handle), "Opening a QUIC listener");
            _handle = handle;
            Port = Start(address, drafts);
        }
        catch
        {
            Close();
            throw;
        }
    }

    public ushort Port { get; }

    /// <summary>Waits for a client that has finished connecting.</summary>
    public ValueTask<QuicConnection> AcceptAsync(CancellationToken cancellationToken) =>
        _connected.Reader.ReadAsync(cancellationToken);

    /// <summary>Stops listening, and closes the connections that nobody accepted.</summary>
    public async ValueTask DisposeAsync()
    {
        if (!_connected.Writer.TryComplete())
        {
            return; // Disposed before.
        }

        Close();

        // MsQuic waits a while for a client that no longer answers, so start every close before waiting for any.
        var closing = new List<Task>();
        while (_connected.Reader.TryRead(out QuicConnection? connection))
        {
            closing.Add(connection.CloseAsync(errorCode: 0));
        }

        await Task.WhenAll(closing).ConfigureAwait(false);
    }

    [UnmanagedCallersOnly]
    private static unsafe int OnEvent(nint listener, nint context, MsQuic.ListenerEvent* e)
    {
        if (e->Type == MsQuic.ListenerEvent.NewConnection)
        {
            var self = (QuicListener)GCHandle.FromIntPtr(context).Target!;
            QuicConnection.Accept(e->Connection, self._configuration, onConnected: self._connected.Writer.TryWrite);
        }

        return 0;
    }

    private unsafe void Close()
    {
        if (_handle != 0)
        {
            MsQuic.Api->ListenerClose(_handle); // Waits until no event is still running.
        }

        _self.Free();
        _configuration.Dispose();
    }

    private unsafe ushort Start(IPEndPoint address, MoqtDraft[] drafts)
    {
        // MsQuic always reads a whole QUIC_ADDR, which is longer than an IPv4 socket address.
        byte* local = stackalloc byte[MsQuic.AddressSize];
        address.Serialize().Buffer.Span.CopyTo(new Span<byte>(local, MsQuic.AddressSize));
        if (address.Address.Equals(IPAddress.IPv6Any))
        {
            // MsQuic takes IPv4 clients too only when the address family, the first two bytes, is unspecified.
            local[0] = local[1] = 0;
        }

        fixed (MsQuic.Buffer* alpns = QuicConfiguration.ToAlpns(drafts))
        {
            MsQuic.ThrowIfFailed(MsQuic.Api->ListenerStart(_handle, alpns, (uint)drafts.Length, local), "Listening for QUIC");
        }

        // Read the port back, since MsQuic may have picked it. In a socket address it always follows the family.
        uint length = MsQuic.AddressSize;
        MsQuic.ThrowIfFailed(MsQuic.Api->GetParam(_handle, MsQuic.ListenerLocalAddress, &length, local), "Reading the QUIC port");
        return BinaryPrimitives.ReadUInt16BigEndian(new ReadOnlySpan<byte>(local + 2, sizeof(ushort)));
    }
}
