using System.Threading.Tasks.Sources;

namespace MoQT.NET.Tests;

/// <summary>Makes each read wait for a single byte, and goes on with the reader as soon as that comes. Writes wait too, for <see cref="FinishWrite"/>.</summary>
internal sealed class WaitingStream : ITransportStream, IValueTaskSource<int>, IValueTaskSource
{
    private ManualResetValueTaskSourceCore<int> _read;
    private ManualResetValueTaskSourceCore<int> _write;
    private Memory<byte> _buffer;

    public bool IsBidirectional => false;

    public Task WritingEnded => throw new NotSupportedException();

    public Task ReadingEnded => throw new NotSupportedException();

    public void Send(ReadOnlySpan<byte> bytes)
    {
        foreach (byte value in bytes)
        {
            _buffer.Span[0] = value;
            _read.SetResult(1);
        }
    }

    public void Fail(Exception error) => _read.SetException(error);

    public ValueTask<int> ReadAsync(Memory<byte> buffer)
    {
        _read.Reset();
        _buffer = buffer;
        return new(this, _read.Version);
    }

    public void FinishWrite() => _write.SetResult(0);

    public ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream, ReadOnlyMemory<byte> more = default)
    {
        _write.Reset();
        return new(this, _write.Version);
    }

    public void Reset(ulong errorCode) => throw new NotSupportedException();

    public void StopReading(ulong errorCode) => throw new NotSupportedException();

    int IValueTaskSource<int>.GetResult(short token) => _read.GetResult(token);

    void IValueTaskSource.GetResult(short token) => _write.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource<int>.GetStatus(short token) => _read.GetStatus(token);

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _write.GetStatus(token);

    void IValueTaskSource<int>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _read.OnCompleted(continuation, state, token, flags);

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _write.OnCompleted(continuation, state, token, flags);
}
