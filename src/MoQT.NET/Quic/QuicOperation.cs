using System.Threading.Tasks.Sources;

namespace MoQT.NET.Quic;

/// <summary>One wait at a time, reused so that reading and writing don't allocate.</summary>
internal sealed class QuicOperation : IValueTaskSource<int>, IValueTaskSource
{
    private ManualResetValueTaskSourceCore<int> _core = new() { RunContinuationsAsynchronously = true };

    public bool IsPending { get; private set; }

    /// <summary>Starts a wait and returns its token. The caller holds the stream's lock, here and when finishing, except for a write that MsQuic reports as sent.</summary>
    public short Start()
    {
        if (IsPending)
        {
            throw new InvalidOperationException("The last call on this stream hasn't finished yet.");
        }

        IsPending = true;
        _core.Reset();
        return _core.Version;
    }

    /// <summary>Completes the wait, if there is one.</summary>
    public void Finish(int result)
    {
        if (IsPending)
        {
            IsPending = false;
            _core.SetResult(result);
        }
    }

    /// <summary>Fails the wait, if there is one.</summary>
    public void Fail(Exception error)
    {
        if (IsPending)
        {
            IsPending = false;
            _core.SetException(error);
        }
    }

    int IValueTaskSource<int>.GetResult(short token) => _core.GetResult(token);

    void IValueTaskSource.GetResult(short token) => _core.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource<int>.GetStatus(short token) => _core.GetStatus(token);

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource<int>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags);

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags);
}
