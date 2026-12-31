using System.Buffers;
using System.Runtime.InteropServices;

namespace MoQT.NET.Quic;

/// <summary>A QUIC stream. It lasts until both directions are over or its connection ends. One read and one write can run at a time.</summary>
/// <remarks>
/// MsQuic owns the memory of what arrives and lends it for the length of a receive event, so whatever nobody waits for is copied right then.
/// That way it can still be read if the other side closes the connection, which it may do as soon as everything has arrived.
/// To hold the other side back, MsQuic is only told that bytes were taken when few enough wait here.
/// <para>
/// MsQuic has to have noted that before it's told again, and before it's told that an event was taken at once. Otherwise, it can forget to hand over
/// what arrives meanwhile: an event that comes first already counts what it was told, and when it gets to the call itself, it finds nothing pending
/// and clears ReceiveDataPending. Versions 2.4.8 to 2.6.5 do this. MsQuic's pull request 6180 is about it.
/// </para>
/// </remarks>
internal sealed class QuicStream : ITransportStream
{
    public const ushort DefaultPriority = 0x7FFF;

    private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _writingEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _readingEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Lock _lock = new();
    private readonly GCHandle _self;
    private readonly QuicOperation _read = new();
    private readonly QuicOperation _write = new();
    private readonly MsQuic.Buffer[] _sending = GC.AllocateArray<MsQuic.Buffer>(2, pinned: true); // MsQuic uses them until the write is over.
    private MemoryHandle _pinned;
    private MemoryHandle _morePinned;
    private readonly UnreadBytes _unread = new();
    private bool _isHeldBack;
    private ulong _untaken; // Bytes that are copied, though MsQuic doesn't know yet that they were taken.
    private nint _marker; // Not 0 while MsQuic may not have noted yet what it was told.
    private Memory<byte> _reading;
    private bool _readToEnd;
    private QuicException? _readError;
    private QuicException? _writeError;
    private readonly ushort _priority;
    private readonly int _maxUnread; // Never 0, because MsQuic wouldn't tell that the stream has ended then.
    private readonly nint _connection; // Valid for as long as the stream's own handle is.
    private nint _handle;

    private unsafe QuicStream(nint connection, nint accepted, bool bidirectional, ushort priority, int maxUnread)
    {
        (_connection, _priority, _maxUnread) = (connection, priority, maxUnread);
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

    public Task ReadingEnded => _readingEnded.Task;

    /// <summary>How many bytes have arrived and wait to be read.</summary>
    public int UnreadLength
    {
        get
        {
            lock (_lock)
            {
                return _unread.Length;
            }
        }
    }

    /// <summary>Completes when the other side has room for the stream.</summary>
    public Task Started => _started.Task;

    public static QuicStream Open(nint connection, bool bidirectional, ushort priority, int maxUnread) =>
        new(connection, accepted: 0, bidirectional, priority, maxUnread);

    public static QuicStream Accept(nint connection, nint handle, bool bidirectional, int maxUnread) => new(connection, handle, bidirectional, DefaultPriority, maxUnread);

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
            if (_unread.Length > 0 || _readToEnd)
            {
                int count = _unread.Take(buffer.Span);
                TellTaken();
                return ValueTask.FromResult(count);
            }

            ThrowIfEnded(_readError);
            short token = _read.Start();
            _reading = buffer;
            return new(_read, token);
        }
    }

    public unsafe ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream, ReadOnlyMemory<byte> more = default)
    {
        lock (_lock)
        {
            ThrowIfEnded(_writeError);
            short token = _write.Start();
            (_pinned, _morePinned) = (bytes.Pin(), more.Pin());
            _sending[0] = new() { Length = (uint)bytes.Length, Data = (byte*)_pinned.Pointer };
            _sending[1] = new() { Length = (uint)more.Length, Data = (byte*)_morePinned.Pointer };
            fixed (MsQuic.Buffer* buffer = _sending)
            {
                if (MsQuic.Failed(MsQuic.Api->StreamSend(_handle, buffer, more.IsEmpty ? 1u : 2u, endStream ? MsQuic.EndOfStream : 0, 0)))
                {
                    Unpin();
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

        // The thread that opens a stream or writes still holds the lock when these events come, if MsQuic is quick.
        // With one processor that happens nearly every time, and waiting would take longer than the work. They don't need it.
        switch (e->Type)
        {
            case MsQuic.StreamEvent.StartComplete when (e->StartFlags & MsQuic.StreamEvent.PeerAcceptedFlag) != 0:
            case MsQuic.StreamEvent.PeerAccepted:
                ushort priority = self._priority; // Set here because MsQuic would make any other thread wait for this one.
                MsQuic.Api->SetParam(handle, MsQuic.StreamPriority, sizeof(ushort), &priority);
                self._started.TrySetResult();
                return 0;
            case MsQuic.StreamEvent.SendComplete:
                self.FinishWrite(canceled: e->SendCanceled != 0);
                return 0;
        }

        lock (self._lock)
        {
            switch (e->Type)
            {
                case MsQuic.StreamEvent.Receive:
                    return self.OnReceive(&e->Received);
                case MsQuic.StreamEvent.PeerSendShutdown:
                    self._readToEnd = true;
                    self._readingEnded.TrySetResult();
                    self._read.Finish(0);
                    break;
                case MsQuic.StreamEvent.PeerSendAborted:
                    self.EndReading(new QuicException($"The other side reset the stream with code 0x{e->PeerErrorCode:x}.", e->PeerErrorCode));
                    break;
                case MsQuic.StreamEvent.PeerReceiveAborted:
                    self.EndWriting(new QuicException($"The other side stopped reading with code 0x{e->PeerErrorCode:x}.", e->PeerErrorCode));
                    break;
                case MsQuic.StreamEvent.ShutdownComplete:
                    self.OnShutdownComplete(e);
                    break;
            }
        }

        return 0;
    }

    private static QuicException Ended() => new("The stream has ended.");

    /// <summary>Fills the buffer of a waiting read and copies the rest.</summary>
    /// <returns>Whether MsQuic can take the bytes as read, or has to wait for <see cref="TellTaken"/>.</returns>
    private unsafe int OnReceive(MsQuic.ReceiveData* received)
    {
        if (_readError is not null)
        {
            return 0; // It isn't wanted any more.
        }

        int read = 0;
        for (uint i = 0; i < received->BufferCount; i++)
        {
            var bytes = new ReadOnlySpan<byte>(received->Buffers[i].Data, (int)received->Buffers[i].Length);
            if (_read.IsPending)
            {
                ReadOnlySpan<byte> part = bytes[..Math.Min(bytes.Length, _reading.Length - read)];
                part.CopyTo(_reading.Span[read..]);
                read += part.Length;
                bytes = bytes[part.Length..];
            }

            _unread.Add(bytes);
        }

        _readToEnd = received->IsLast;
        if (_readToEnd)
        {
            _readingEnded.TrySetResult();
        }

        if (read > 0 || _readToEnd)
        {
            _read.Finish(read);
        }

        _isHeldBack = HasTooMuch() || (_marker != 0 && !_readToEnd);
        if (_isHeldBack)
        {
            _untaken += received->TotalLength;
            return MsQuic.Pending;
        }

        if (_untaken > 0) // At the end of the stream.
        {
            MsQuic.Api->StreamReceiveComplete(_handle, _untaken);
            _untaken = 0;
        }

        return 0;
    }

    /// <summary>
    /// Whether the other side has to wait before it can send more. A stream that has ended stays open until all of it is read,
    /// because the other side could open any number of short ones otherwise.
    /// </summary>
    private bool HasTooMuch() => _unread.Length > (_readToEnd ? 0 : _maxUnread);

    /// <summary>Lets the other side go on once enough has been read.</summary>
    private unsafe void TellTaken()
    {
        if (!_isHeldBack || HasTooMuch() || (_marker != 0 && !_readToEnd) || _handle == 0)
        {
            return;
        }

        _isHeldBack = false;
        if (_readToEnd)
        {
            // StreamReceiveComplete can miss an end that came without any bytes, if MsQuic is still busy with that event.
            MsQuic.Api->StreamShutdown(_handle, MsQuic.AbortReceiving, 0);
        }
        else
        {
            MsQuic.Api->StreamReceiveComplete(_handle, _untaken);
            _untaken = 0;
            nint marker; // A stream that's never started, so nothing is sent for it. MsQuic does this in order, so it has noted the call when this stream's last event comes.
            if (!MsQuic.Failed(MsQuic.Api->StreamOpen(_connection, MsQuic.UnidirectionalStream, &OnNoted, GCHandle.ToIntPtr(_self), &marker)))
            {
                _marker = marker;
                MsQuic.Api->StreamShutdown(marker, MsQuic.AbortNow, 0);
            }
        }
    }

    [UnmanagedCallersOnly]
    private static unsafe int OnNoted(nint marker, nint context, MsQuic.StreamEvent* e)
    {
        if (e->Type == MsQuic.StreamEvent.ShutdownComplete)
        {
            var self = (QuicStream)GCHandle.FromIntPtr(context).Target!;
            lock (self._lock)
            {
                self.CloseMarker();
                self.TellTaken();
            }
        }

        return 0;
    }

    private unsafe void CloseMarker()
    {
        nint marker = _marker;
        _marker = 0; // First, because closing one that MsQuic hasn't ended yet brings its last event at once, before the call returns.
        if (marker != 0)
        {
            MsQuic.Api->StreamClose(marker);
        }
    }

    private void DropUnread()
    {
        _readToEnd &= _unread.Length == 0;
        _unread.Clear();
    }

    private void Unpin()
    {
        _pinned.Dispose();
        _morePinned.Dispose();
    }

    /// <summary>Runs without the lock. Nothing else touches the write until it's finished, apart from <see cref="_writeError"/>, which can come at any time.</summary>
    private void FinishWrite(bool canceled)
    {
        Unpin();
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
    private unsafe void OnShutdownComplete(MsQuic.StreamEvent* e)
    {
        bool isClosedByPeer = (e->ShutdownFlags & MsQuic.StreamEvent.ClosedByPeerFlags) == MsQuic.StreamEvent.ClosedByPeerFlags;
        bool isClosedHere = !isClosedByPeer && (e->ShutdownFlags & MsQuic.StreamEvent.ClosedByApplicationFlag) != 0;
        if (isClosedHere)
        {
            DropUnread();
        }

        nint handle = _handle;
        _handle = 0; // Before the marker's last event, which would open another one otherwise. That one's event would come when this object is gone.
        CloseMarker();
        MsQuic.Api->StreamClose(handle);
        _self.Free();
        var ended = new QuicException("The stream has ended.", isClosedByPeer ? e->ConnectionErrorCode : null)
        {
            IsConnectionLost = e->IsConnectionOver != 0 && !isClosedHere,
        };
        _started.TrySetException(ended);
        _ = _started.Task.Exception; // Seen, even if nobody is waiting for the stream to start.
        _readError ??= ended; // What has arrived can still be read.
        _readingEnded.TrySetResult();
        _read.Fail(_readError);
        EndWriting(ended);
        _write.Fail(_writeError!);
    }

    private void EndReading(QuicException reason)
    {
        DropUnread();
        _readError ??= reason;
        _readingEnded.TrySetResult();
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
