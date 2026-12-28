namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Track Alias": finds the subscription that a stream of objects belongs to.</summary>
internal sealed class SubscriptionTable
{
    private readonly Dictionary<ulong, Subscription> _subscriptions = [];
    private TaskCompletionSource _added = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Adds a subscription under the alias that the publisher chose, which one that is over may have had before.</summary>
    public void Add(Subscription subscription)
    {
        ulong alias = subscription.Answer.TrackAlias;
        lock (_subscriptions)
        {
            if (_subscriptions.TryGetValue(alias, out Subscription? other) && !other.Done.IsCompleted)
            {
                throw other.Track == subscription.Track
                    ? new NotSupportedException("The publisher uses one alias for two subscriptions to this track, so their objects can't be told apart.")
                    : new MoqtException(SessionError.DuplicateTrackAlias, $"Two tracks have the alias {alias}.");
            }

            _subscriptions[alias] = subscription;
            _added.SetResult();
            _added = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }

    /// <summary>Objects can arrive before the answer that names their alias, so this waits for it. Returns null if it doesn't come.</summary>
    public async Task<Subscription?> FindAsync(ulong alias, TimeSpan limit)
    {
        Task? timeout = null;
        while (true)
        {
            Task added;
            lock (_subscriptions)
            {
                if (_subscriptions.TryGetValue(alias, out Subscription? subscription))
                {
                    return subscription;
                }

                added = _added.Task;
            }

            timeout ??= Task.Delay(limit);
            if (await Task.WhenAny(added, timeout).ConfigureAwait(false) == timeout)
            {
                return null;
            }
        }
    }

    public void Remove(Subscription subscription)
    {
        ulong alias = subscription.Answer.TrackAlias;
        lock (_subscriptions)
        {
            if (_subscriptions.GetValueOrDefault(alias) == subscription) // Another one may have the alias by now.
            {
                _subscriptions.Remove(alias);
            }
        }
    }
}
