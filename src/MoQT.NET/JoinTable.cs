using System.Collections.Concurrent;

namespace MoQT.NET;

/// <summary>Draft 18, section "Joining Fetches": finds the subscription that a fetch belongs to, by the number of the request that started it.</summary>
/// <param name="time">What limits are measured with.</param>
internal sealed class JoinTable(TimeProvider time)
{
    private readonly ConcurrentDictionary<ulong, (TaskCompletionSource Known, TaskCompletionSource<Publication?> Started)> _subscriptions = [];

    /// <summary>Notes that there is such a request, which may take a while to be answered.</summary>
    public void Expect(ulong id) => Get(id).Known.TrySetResult();

    public void Add(ulong id, Publication publication)
    {
        Expect(id);
        Get(id).Started.TrySetResult(publication);
    }

    /// <summary>Forgets a subscription that is over, or that was refused.</summary>
    public void Remove(ulong id)
    {
        if (_subscriptions.TryRemove(id, out (TaskCompletionSource Known, TaskCompletionSource<Publication?> Started) removed))
        {
            removed.Started.TrySetResult(null);
            removed.Known.TrySetResult();
        }
    }

    /// <summary>Waits until the subscription has started. Returns null if it doesn't, or if there is no such request after the limit, because streams can overtake each other.</summary>
    public async Task<Publication?> FindAsync(ulong id, TimeSpan limit)
    {
        (TaskCompletionSource known, TaskCompletionSource<Publication?> started) = Get(id);
        await known.Task.WaitAsync(limit, time).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!known.Task.IsCompleted)
        {
            Remove(id);
        }

        return await started.Task.ConfigureAwait(false);
    }

    private (TaskCompletionSource Known, TaskCompletionSource<Publication?> Started) Get(ulong id) => _subscriptions.GetOrAdd(
        id, static _ => (new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously)));
}
