using System.Runtime.InteropServices;
using System.Text;

namespace MoQT.NET.Quic;

/// <summary>A QUIC connection. MsQuic reports everything through <see cref="OnEvent"/>, one event at a time.</summary>
internal sealed class QuicConnection : IAsyncDisposable
{
    private readonly TaskCompletionSource _connected = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<QuicException> _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Lock _handleLock = new();
    private readonly GCHandle _self;
    private nint _handle;
    private QuicException? _closeReason;

    private unsafe QuicConnection()
    {
        _self = GCHandle.Alloc(this);
        nint handle;
        int status = MsQuic.Api->ConnectionOpen(MsQuic.Registration, &OnEvent, GCHandle.ToIntPtr(_self), &handle);
        if (MsQuic.Failed(status))
        {
            _self.Free();
            MsQuic.ThrowIfFailed(status, "Opening a QUIC connection");
        }

        _handle = handle;
    }

    /// <summary>Completes when the connection has ended, with the reason. It never fails.</summary>
    public Task<QuicException> Closed => _closed.Task;

    /// <param name="host">The server's name, which its certificate has to match.</param>
    /// <param name="port">The server's port.</param>
    /// <param name="drafts">The drafts to offer.</param>
    /// <param name="trustedCertificateFile">A PEM file to trust in place of the system's certificates, or null.</param>
    /// <param name="cancellationToken">Gives up on connecting.</param>
    public static async Task<QuicConnection> ConnectAsync(
        string host, ushort port, MoqtDraft[] drafts, string? trustedCertificateFile, CancellationToken cancellationToken)
    {
        using var configuration = QuicConfiguration.ForClient(drafts, trustedCertificateFile);
        var connection = new QuicConnection();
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

    /// <summary>Ends the connection and tells the other side why.</summary>
    public Task CloseAsync(ulong errorCode)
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
                self._connected.TrySetResult();
                break;
            case MsQuic.ConnectionEvent.ShutdownByTransport:
                self._closeReason = new QuicException($"The QUIC connection failed with MsQuic status 0x{e->TransportStatus:x}.");
                break;
            case MsQuic.ConnectionEvent.ShutdownComplete:
                self.OnShutdownComplete();
                break;
        }

        return 0;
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
            MsQuic.Api->ConnectionClose(_handle);
            _handle = 0;
        }

        _self.Free();
        QuicException reason = _closeReason ?? new QuicException("The connection was closed.");
        _connected.TrySetException(reason);
        _ = _connected.Task.Exception; // Seen, even if nobody is waiting to connect.
        _closed.TrySetResult(reason);
    }
}
