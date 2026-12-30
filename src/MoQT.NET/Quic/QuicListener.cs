using System.Buffers.Binary;
using System.Net;
using System.Runtime.InteropServices;
using System.Security.Cryptography.X509Certificates;

namespace MoQT.NET.Quic;

/// <summary>Listens for QUIC connections.</summary>
internal sealed class QuicListener : IDisposable
{
    private readonly Lock _lock = new();
    private readonly GCHandle _self;
    private readonly MoqtOptions _options;
    private readonly Func<bool> _hasRoom;
    private readonly Action<QuicConnection> _onConnection;
    private readonly ConnectionLimit _limit;
    private QuicConfiguration _configuration;
    private nint _handle;
    private bool _isDisposed;

    /// <param name="address">Where to listen. Port 0 picks a free one, and the IPv6 "any" address takes IPv4 too.</param>
    /// <param name="options">The drafts to accept, and the limits of each connection.</param>
    /// <param name="certificates">The server's certificate with its private key, and any others that the client needs to check it.</param>
    /// <param name="hasRoom">Whether another client can connect. If not, it's refused.</param>
    /// <param name="onConnection">Gets each connection as soon as it starts, and has to close it if it never gets connected.</param>
    public unsafe QuicListener(IPEndPoint address, MoqtOptions options, X509Certificate2Collection certificates, Func<bool> hasRoom, Action<QuicConnection> onConnection)
    {
        (_options, _hasRoom, _onConnection) = (options, hasRoom, onConnection);
        _limit = new ConnectionLimit(options.MaxSessions, options.MaxSessionsPerAddress);
        _configuration = QuicConfiguration.ForServer(options, certificates);
        _self = GCHandle.Alloc(this);
        try
        {
            nint handle;
            MsQuic.ThrowIfFailed(MsQuic.Api->ListenerOpen(MsQuic.Registration, &OnEvent, GCHandle.ToIntPtr(_self), &handle), "Opening a QUIC listener");
            _handle = handle;
            Port = Start(address);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public ushort Port { get; }

    /// <summary>Uses other certificates for the clients that connect from now on.</summary>
    public void Use(X509Certificate2Collection certificates)
    {
        var other = QuicConfiguration.ForServer(_options, certificates);
        lock (_lock)
        {
            if (!_isDisposed)
            {
                (_configuration, other) = (other, _configuration);
            }
        }

        other.Dispose(); // MsQuic keeps it for as long as a connection needs it.
        ObjectDisposedException.ThrowIf(_isDisposed, this);
    }

    /// <summary>Stops listening. Connections stay open.</summary>
    public unsafe void Dispose()
    {
        lock (_lock)
        {
            if (_isDisposed)
            {
                return;
            }

            _isDisposed = true; // From here on, the configuration stays the same.
        }

        if (_handle != 0) // MsQuic may have failed to open it.
        {
            MsQuic.Api->ListenerClose(_handle); // Waits until no event is still running, so it can't be in the lock, which those take too.
        }

        _self.Free();
        _configuration.Dispose();
    }

    [UnmanagedCallersOnly]
    private static unsafe int OnEvent(nint listener, nint context, MsQuic.ListenerEvent* e)
    {
        if (e->Type != MsQuic.ListenerEvent.NewConnection)
        {
            return 0;
        }

        var self = (QuicListener)GCHandle.FromIntPtr(context).Target!;
        lock (self._lock) // MsQuic tells about new connections on several threads, and each has to see the ones before it.
        {
            IDisposable? counted;
            if (!self._hasRoom() || (counted = self._limit.TryAdd(RemoteAddress(e->Info))) is null)
            {
                return MsQuic.Refused;
            }

            var connection = QuicConnection.Accept(e->Connection, self._configuration, self._options);
            _ = connection.Closed.ContinueWith(static (_, token) => ((IDisposable)token!).Dispose(), counted, TaskScheduler.Default); // Free the place once it has fully closed.
            self._onConnection(connection);
        }

        return 0;
    }

    private static unsafe IPAddress RemoteAddress(void* info)
    {
        // QUIC_NEW_CONNECTION_INFO holds the version, then the local and remote QUIC_ADDR pointers, so the remote one is the third word.
        byte* address = *(byte**)((byte*)info + (2 * sizeof(nint)));

        // A QUIC_ADDR is a native sockaddr. Its family is the first two bytes: AF_INET is 2 everywhere, and anything else is an IPv6 address.
        return *(ushort*)address == 2
            ? new IPAddress(new ReadOnlySpan<byte>(address + 4, 4))
            : new IPAddress(new ReadOnlySpan<byte>(address + 8, 16));
    }

    private unsafe ushort Start(IPEndPoint address)
    {
        // MsQuic always reads a whole QUIC_ADDR, which is longer than an IPv4 socket address.
        byte* local = stackalloc byte[MsQuic.AddressSize];
        address.Serialize().Buffer.Span.CopyTo(new Span<byte>(local, MsQuic.AddressSize));
        if (address.Address.Equals(IPAddress.IPv6Any))
        {
            // MsQuic takes IPv4 clients too only when the address family, the first two bytes, is unspecified.
            local[0] = local[1] = 0;
        }

        MsQuic.Buffer[] names = QuicConfiguration.ToAlpns(_options.Drafts, isServer: true);
        fixed (MsQuic.Buffer* alpns = names)
        {
            MsQuic.ThrowIfFailed(MsQuic.Api->ListenerStart(_handle, alpns, (uint)names.Length, local), $"Listening on UDP port {address.Port}, which another program may use,");
        }

        // Read the port back, since MsQuic may have picked it. In a socket address it always follows the family.
        uint length = MsQuic.AddressSize;
        MsQuic.ThrowIfFailed(MsQuic.Api->GetParam(_handle, MsQuic.ListenerLocalAddress, &length, local), "Reading the QUIC port");
        return BinaryPrimitives.ReadUInt16BigEndian(new ReadOnlySpan<byte>(local + 2, sizeof(ushort)));
    }
}
