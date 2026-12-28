using System.Runtime.InteropServices;

namespace MoQT.NET.Quic;

/// <summary>A QUIC stream. It lasts until both directions are over or its connection ends.</summary>
internal sealed class QuicStream
{
    private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Lock _lock = new();
    private readonly GCHandle _self;
    private nint _handle;

    private unsafe QuicStream(nint connection, nint accepted, bool bidirectional)
    {
        IsBidirectional = bidirectional;
        _self = GCHandle.Alloc(this);
        delegate* unmanaged<nint, nint, MsQuic.StreamEvent*, int> handler = &OnEvent;
        nint context = GCHandle.ToIntPtr(_self);
        if (accepted != 0)
        {
            _handle = accepted;
            MsQuic.Api->SetCallbackHandler(accepted, handler, context);
            return;
        }

        lock (_lock)
        {
            nint handle;
            int status = MsQuic.Api->StreamOpen(connection, bidirectional ? 0 : MsQuic.UnidirectionalStream, handler, context, &handle);
            if (MsQuic.Failed(status))
            {
                _self.Free();
                MsQuic.ThrowIfFailed(status, "Opening a stream");
            }

            _handle = handle;
            if (MsQuic.Failed(MsQuic.Api->StreamStart(handle, MsQuic.StartImmediately | MsQuic.EndIfNotStarted | MsQuic.ReportPeerAccepted)))
            {
                Abort();
            }
        }
    }

    public bool IsBidirectional { get; }

    /// <summary>Completes when the other side has room for the stream.</summary>
    public Task Started => _started.Task;

    public static QuicStream Open(nint connection, bool bidirectional) => new(connection, accepted: 0, bidirectional);

    public static QuicStream Accept(nint handle, bool bidirectional) => new(connection: 0, handle, bidirectional);

    /// <summary>Ends both directions at once. Its last event follows, whatever state the stream is in.</summary>
    public unsafe void Abort()
    {
        lock (_lock)
        {
            if (_handle != 0)
            {
                MsQuic.Api->StreamShutdown(_handle, MsQuic.AbortNow, 0);
            }
        }
    }

    [UnmanagedCallersOnly]
    private static unsafe int OnEvent(nint handle, nint context, MsQuic.StreamEvent* e)
    {
        var self = (QuicStream)GCHandle.FromIntPtr(context).Target!;
        switch (e->Type)
        {
            case MsQuic.StreamEvent.StartComplete when (e->StartFlags & MsQuic.StreamEvent.PeerAcceptedFlag) != 0:
            case MsQuic.StreamEvent.PeerAccepted:
                self._started.TrySetResult();
                break;
            case MsQuic.StreamEvent.ShutdownComplete:
                self.OnShutdownComplete();
                break;
        }

        return 0;
    }

    /// <summary>The last event, after which the handle can go. Taking the lock keeps other calls off it.</summary>
    private unsafe void OnShutdownComplete()
    {
        lock (_lock)
        {
            MsQuic.Api->StreamClose(_handle);
            _handle = 0;
        }

        _self.Free();
        _started.TrySetException(new QuicException("The stream has ended."));
        _ = _started.Task.Exception; // Seen, even if nobody is waiting for the stream to start.
    }
}
