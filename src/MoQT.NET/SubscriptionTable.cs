namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Track Alias": finds the subscription that a stream of objects belongs to.</summary>
internal sealed class SubscriptionTable
{
    private readonly Dictionary<ulong, TaskCompletionSource<Subscription>> _entries = [];

    /// <summary>Adds a subscription under the alias that the publisher chose, which one that is over may have had before.</summary>
    public void Add(Subscription subscription)
    {
        ulong alias = subscription.Answer.TrackAlias;
        lock (_entries)
        {
            if (_entries.TryGetValue(alias, out TaskCompletionSource<Subscription>? entry) && entry.Task.IsCompleted)
            {
                Subscription other = entry.Task.Result;
                if (!other.Done.IsCompleted)
                {
                    throw other.Track == subscription.Track
                        ? new NotSupportedException("The publisher uses one alias for two subscriptions to this track, so their objects can't be told apart.")
                        : new MoqtException(SessionError.DuplicateTrackAlias, $"Two tracks have the alias {alias}.");
                }

                _entries.Remove(alias);
            }

            Entry(alias).SetResult(subscription);
        }
    }

    /// <summary>Objects can arrive before the answer that names their alias, so this waits for it. Returns null if it doesn't come.</summary>
    public async Task<Subscription?> FindAsync(ulong alias, TimeSpan limit)
    {
        TaskCompletionSource<Subscription> entry;
        lock (_entries)
        {
            entry = Entry(alias);
        }

        try
        {
            return await entry.Task.WaitAsync(limit).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            lock (_entries)
            {
                if (entry.Task.IsCompleted)
                {
                    return entry.Task.Result;
                }

                Remove(alias, entry);
                return null;
            }
        }
    }

    public void Remove(Subscription subscription)
    {
        ulong alias = subscription.Answer.TrackAlias;
        lock (_entries)
        {
            if (_entries.TryGetValue(alias, out TaskCompletionSource<Subscription>? entry) && entry.Task.IsCompleted && entry.Task.Result == subscription)
            {
                _entries.Remove(alias);
            }
        }
    }

    private TaskCompletionSource<Subscription> Entry(ulong alias)
    {
        if (!_entries.TryGetValue(alias, out TaskCompletionSource<Subscription>? entry))
        {
            _entries[alias] = entry = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        return entry;
    }

    /// <summary>Removes the entry, unless another one has taken its place.</summary>
    private void Remove(ulong alias, TaskCompletionSource<Subscription> entry)
    {
        if (_entries.GetValueOrDefault(alias) == entry)
        {
            _entries.Remove(alias);
        }
    }
}
