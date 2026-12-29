using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace MoQT.NET;

/// <summary>
/// Hands out reads that are safe to misuse. A pooled read is used again by any other reader once it has been awaited, so awaiting it twice could
/// take someone else's result. Here, that only fails, and so does a read that starts before the last one has been awaited. A read allocates nothing.
/// </summary>
internal sealed class ReadGuard : IValueTaskSource<bool>, IValueTaskSource<int>
{
    private readonly Action _onRead;
    private ManualResetValueTaskSourceCore<int> _core;
    private ConfiguredValueTaskAwaitable<int>.ConfiguredValueTaskAwaiter _reading;
    private bool _isBusy;

    public ReadGuard() => _onRead = OnRead;

    /// <summary>Starts a read that only tells yes or no, which it returns as 1 or 0.</summary>
    public ValueTask<bool> StartAsync(Func<Memory<byte>, ValueTask<int>> read) =>
        TryStart(read, buffer: default, out short token) ? new(this, token) : ValueTask.FromException<bool>(Busy());

    public ValueTask<int> StartAsync(Func<Memory<byte>, ValueTask<int>> read, Memory<byte> buffer) =>
        TryStart(read, buffer, out short token) ? new(this, token) : ValueTask.FromException<int>(Busy());

    int IValueTaskSource<int>.GetResult(short token) => GetResult(token);

    bool IValueTaskSource<bool>.GetResult(short token) => GetResult(token) != 0;

    ValueTaskSourceStatus IValueTaskSource<int>.GetStatus(short token) => _core.GetStatus(token);

    ValueTaskSourceStatus IValueTaskSource<bool>.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource<int>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags);

    void IValueTaskSource<bool>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags);

    private static InvalidOperationException Busy() => new("The last read hasn't been awaited yet.");

    private bool TryStart(Func<Memory<byte>, ValueTask<int>> read, Memory<byte> buffer, out short token)
    {
        token = 0;
        if (Interlocked.Exchange(ref _isBusy, true))
        {
            return false;
        }

        token = _core.Version;
        Watch(read(buffer));
        return true;
    }

    private void Watch(ValueTask<int> reading)
    {
        _reading = reading.ConfigureAwait(false).GetAwaiter();
        if (_reading.IsCompleted)
        {
            OnRead();
        }
        else
        {
            _reading.UnsafeOnCompleted(_onRead);
        }
    }

    private void OnRead()
    {
        try
        {
            _core.SetResult(_reading.GetResult());
        }
        catch (Exception e)
        {
            _core.SetException(e);
        }
    }

    private int GetResult(short token)
    {
        if (_core.GetStatus(token) == ValueTaskSourceStatus.Pending) // This throws if the token is an old one.
        {
            throw new InvalidOperationException("The read isn't over.");
        }

        try
        {
            return _core.GetResult(token);
        }
        finally
        {
            _core.Reset();
            Volatile.Write(ref _isBusy, false);
        }
    }
}
