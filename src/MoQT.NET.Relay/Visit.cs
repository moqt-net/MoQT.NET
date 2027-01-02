namespace MoQT.NET.Relay;

/// <summary>A session at the relay.</summary>
/// <param name="session">The client's session.</param>
/// <param name="id">Its number in the logs.</param>
/// <param name="stopping">Cancelled when nothing should go on any more.</param>
internal sealed class Visit(MoqtSession session, long id, CancellationToken stopping)
{
    private readonly HashSet<Task> _running = [];

    public MoqtSession Session => session;

    public long Id => id;

    public CancellationToken Stopping => stopping;

    /// <summary>Goes on with a part of its work, which the other parts don't wait for.</summary>
    public void Start(Func<Task> work)
    {
        Task task = work();
        lock (_running)
        {
            _running.Add(task);
        }

        task.ContinueWith(Forget, CancellationToken.None, TaskContinuationOptions.OnlyOnRanToCompletion, TaskScheduler.Default);
    }

    /// <summary>Waits for all of that. If more starts after this, it ends by itself, because the session has ended.</summary>
    public Task EndAsync()
    {
        lock (_running)
        {
            return Task.WhenAll(_running);
        }
    }

    private void Forget(Task task)
    {
        lock (_running)
        {
            _running.Remove(task);
        }
    }
}
