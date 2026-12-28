using System.Buffers;
using System.Runtime.InteropServices;

namespace MoQT.NET.Quic;

/// <summary>A QUIC stream. It lasts until both directions are over or its connection ends. One read and one write can run at a time.</summary>
internal sealed class QuicStream : ITransportStream
{
    public const ushort DefaultPriority = 0x7FFF;

    private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _writingEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Lock _lock = new();
    private readonly GCHandle _self;
    private readonly QuicOperation _read = new();
    private readonly QuicOperation _write = new();
    private readonly MsQuic.Buffer[] _sending = GC.AllocateArray<MsQuic.Buffer>(1, pinned: true); // MsQuic uses it until the write is over.
    private MemoryHandle _pinned;
    private Memory<byte> _reading;
    private bool _readToEnd;
    private QuicException? _readError;
    private QuicException? _writeError;
    private readonly ushort _priority;
    private nint _handle;

    private unsafe QuicStream(nint connection, nint accepted, bool bidirectional, ushort priority)
    {
        _priority = priority;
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
            if (MsQuic.Failed(MsQuic.Api->StreamStart(handle, MsQuic.EndIfNotStarted | MsQuic.ReportPeerAccepted)))
            {
                Abort();
            }
        }
    }

    public bool IsBidirectional { get; }

    public Task WritingEnded => _writingEnded.Task;

    /// <summary>Completes when the other side has room for the stream.</summary>
    public Task Started => _started.Task;

    public static QuicStream Open(nint connection, bool bidirectional, ushort priority) => new(connection, accepted: 0, bidirectional, priority);

    public static QuicStream Accept(nint handle, bool bidirectional) => new(connection: 0, handle, bidirectional, DefaultPriority);

    /// <summary>Ends both directions at once. Its last event follows, whatever state the stream is in.</summary>
    public void Abort() => Shutdown(MsQuic.AbortNow, errorCode: 0);

    /// <summary>Gives up on sending, drops what hasn't arrived yet and tells the other side why. A waiting write fails.</summary>
    public void Reset(ulong errorCode) => Shutdown(MsQuic.AbortSending, errorCode);

    /// <summary>Drops what hasn't been read yet and asks the other side to stop sending. A waiting read fails.</summary>
    public void StopReading(ulong errorCode) => Shutdown(MsQuic.AbortReceiving, errorCode);

    /// <summary>Waits for bytes and copies them into <paramref name="buffer"/>. Returns 0 at the end of the stream.</summary>
    public unsafe ValueTask<int> ReadAsync(Memory<byte> buffer)
    {
        ArgumentOutOfRangeException.ThrowIfZero(buffer.Length);
        lock (_lock)
        {
            if (_readToEnd)
            {
                return ValueTask.FromResult(0);
            }

            ThrowIfEnded(_readError);
            short token = _read.Start();
            _reading = buffer;
            if (MsQuic.Failed(MsQuic.Api->StreamReceiveSetEnabled(_handle, 1)))
            {
                _read.Fail(Ended());
            }

            return new(_read, token);
        }
    }

    /// <summary>Sends bytes, which have to stay as they are until this completes.</summary>
    public unsafe ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream)
    {
        lock (_lock)
        {
            ThrowIfEnded(_writeError);
            short token = _write.Start();
            _pinned = bytes.Pin();
            _sending[0] = new() { Length = (uint)bytes.Length, Data = (byte*)_pinned.Pointer };
            fixed (MsQuic.Buffer* buffer = _sending)
            {
                if (MsQuic.Failed(MsQuic.Api->StreamSend(_handle, buffer, 1, endStream ? MsQuic.EndOfStream : 0, 0)))
                {
                    _pinned.Dispose();
                    _write.Fail(Ended());
                }
            }

            return new(_write, token);
        }
    }

    [UnmanagedCallersOnly]
    private static unsafe int OnEvent(nint handle, nint context, MsQuic.StreamEvent* e)
    {
        var self = (QuicStream)GCHandle.FromIntPtr(context).Target!;
        lock (self._lock)
        {
            switch (e->Type)
            {
                case MsQuic.StreamEvent.StartComplete when (e->StartFlags & MsQuic.StreamEvent.PeerAcceptedFlag) != 0:
                case MsQuic.StreamEvent.PeerAccepted:
                    ushort priority = self._priority; // Set here because MsQuic would make any other thread wait for this one.
                    MsQuic.Api->SetParam(handle, MsQuic.StreamPriority, sizeof(ushort), &priority);
                    self._started.TrySetResult();
                    break;
                case MsQuic.StreamEvent.Receive:
                    self.OnReceive(&e->Received);
                    break;
                case MsQuic.StreamEvent.SendComplete:
                    self.FinishWrite(canceled: e->SendCanceled != 0);
                    break;
                case MsQuic.StreamEvent.PeerSendShutdown:
                    self._readToEnd = true;
                    self._read.Finish(0);
                    break;
                case MsQuic.StreamEvent.PeerSendAborted:
                    self.EndReading(new QuicException($"The other side reset the stream with code 0x{e->PeerErrorCode:x}.", e->PeerErrorCode));
                    break;
                case MsQuic.StreamEvent.PeerReceiveAborted:
                    self.EndWriting(new QuicException($"The other side stopped reading with code 0x{e->PeerErrorCode:x}.", e->PeerErrorCode));
                    break;
                case MsQuic.StreamEvent.ShutdownComplete:
                    self.OnShutdownComplete((e->ShutdownFlags & MsQuic.StreamEvent.ClosedByPeerFlags) == MsQuic.StreamEvent.ClosedByPeerFlags ? e->ConnectionErrorCode : null);
                    break;
            }
        }

        return 0;
    }

    private static QuicException Ended(ulong? connectionErrorCode = null) => new("The stream has ended.", connectionErrorCode);

    /// <summary>Hands over as much as the reader has room for. Taking less than there is stops these events until the next read.</summary>
    private unsafe void OnReceive(MsQuic.ReceiveData* received)
    {
        int copied = 0;
        for (uint i = 0; _read.IsPending && i < received->BufferCount && copied < _reading.Length; i++)
        {
            var bytes = new ReadOnlySpan<byte>(received->Buffers[i].Data, (int)received->Buffers[i].Length);
            bytes = bytes[..Math.Min(bytes.Length, _reading.Length - copied)];
            bytes.CopyTo(_reading.Span[copied..]);
            copied += bytes.Length;
        }

        received->TotalLength = (ulong)copied;
        if (copied > 0)
        {
            _read.Finish(copied);
        }
    }

    private void FinishWrite(bool canceled)
    {
        _pinned.Dispose();
        if (_writeError is not null)
        {
            _write.Fail(_writeError);
        }
        else if (!canceled)
        {
            _write.Finish(0);
        }

        // Otherwise the connection is closing, and the stream's last event brings the reason.
    }

    /// <summary>
    /// The last event, after which the handle can go. The lock keeps other calls off it.
    /// It's QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE, and a one-way stream that this side ended only gets it once the other side has acknowledged everything.
    /// </summary>
    private unsafe void OnShutdownComplete(ulong? connectionErrorCode)
    {
        MsQuic.Api->StreamClose(_handle);
        _handle = 0;
        _self.Free();
        QuicException ended = Ended(connectionErrorCode);
        _started.TrySetException(ended);
        _ = _started.Task.Exception; // Seen, even if nobody is waiting for the stream to start.
        EndReading(ended);
        EndWriting(ended);
        _write.Fail(_writeError!);
    }

    private void EndReading(QuicException reason)
    {
        _readError ??= reason;
        _read.Fail(_readError);
    }

    /// <summary>Fails later writes. One that's waiting goes on until MsQuic is done with its bytes.</summary>
    private void EndWriting(QuicException reason)
    {
        _writeError ??= reason;
        _writingEnded.TrySetResult();
    }

    private unsafe void Shutdown(uint directions, ulong errorCode)
    {
        lock (_lock)
        {
            if ((directions & MsQuic.AbortSending) != 0)
            {
                EndWriting(Ended());
            }

            if ((directions & MsQuic.AbortReceiving) != 0)
            {
                EndReading(Ended());
            }

            if (_handle != 0)
            {
                MsQuic.Api->StreamShutdown(_handle, directions, errorCode);
            }
        }
    }

    private static void ThrowIfEnded(QuicException? reason)
    {
        if (reason is not null)
        {
            throw reason;
        }
    }
}
