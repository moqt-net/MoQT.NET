namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Track Alias": finds the subscription that a stream of objects belongs to.</summary>
/// <param name="time">What limits are measured with.</param>
/// <param name="hasOnePerTrack">Whether a track can only have one subscription at a time.</param>
internal sealed class SubscriptionTable(TimeProvider time, bool hasOnePerTrack = false)
{
    private readonly Dictionary<ulong, Subscription> _subscriptions = [];
    private readonly Dictionary<CancellationTokenSource, TrackName> _requests = [];
    private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Notes that this side waits for an answer about a track.</summary>
    /// <param name="track">The track.</param>
    /// <param name="giveUp">Cancels the request.</param>
    public void StartRequest(TrackName track, CancellationTokenSource giveUp)
    {
        lock (_subscriptions)
        {
            _requests.Add(giveUp, track);
        }
    }

    public void EndRequest(CancellationTokenSource giveUp)
    {
        lock (_subscriptions)
        {
            _requests.Remove(giveUp);
            OnChanged();
        }
    }

    /// <summary>
    /// Draft 18, section "Subscriptions": a request that waits for its answer has to be over before this side accepts an offer of the same track.
    /// Completes when it is.
    /// </summary>
    public Task CancelRequestsAsync(TrackName track)
    {
        lock (_subscriptions)
        {
            // Inside the lock, so that none is disposed of yet. What follows from it runs outside.
            return Task.WhenAll(_requests.Where(request => hasOnePerTrack && request.Value == track).Select(request => request.Key.CancelAsync()));
        }
    }

    /// <summary>Adds a subscription under the alias that the publisher chose, which one that is over may have had before.</summary>
    public void Add(Subscription subscription)
    {
        ulong alias = subscription.Answer.TrackAlias;
        lock (_subscriptions)
        {
            if (hasOnePerTrack && _subscriptions.Values.Any(other => other.Track == subscription.Track && !other.Done.IsCompleted))
            {
                throw new MoqtException("There is a subscription to this track already.");
            }

            if (_subscriptions.TryGetValue(alias, out Subscription? other) && !other.Done.IsCompleted)
            {
                throw other.Track == subscription.Track
                    ? new MoqtException("The publisher uses one alias for two subscriptions to this track, so their objects can't be told apart.")
                    : new SessionException(SessionError.DuplicateTrackAlias, $"Two tracks have the alias {alias}.");
            }

            _subscriptions[alias] = subscription;
            OnChanged();
        }
    }

    /// <summary>
    /// Objects can arrive before the answer that names their alias, so this waits for it. Returns null if it doesn't come.
    /// An alias that a subscription had can be the next one's for the same track, so this also waits if there is such a request.
    /// </summary>
    public async ValueTask<Subscription?> FindAsync(ulong alias, TimeSpan limit)
    {
        Task? timeout = null;
        while (true)
        {
            Task changed;
            lock (_subscriptions)
            {
                if (_subscriptions.TryGetValue(alias, out Subscription? subscription)
                    && !(subscription.IsComplete && _requests.ContainsValue(subscription.Track)))
                {
                    return subscription;
                }

                changed = _changed.Task;
            }

            timeout ??= Task.Delay(limit, time);
            if (await Task.WhenAny(changed, timeout).ConfigureAwait(false) == timeout)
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

    private void OnChanged()
    {
        _changed.SetResult();
        _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
