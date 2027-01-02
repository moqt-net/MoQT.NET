using System.Diagnostics.CodeAnalysis;

namespace MoQT.NET.Relay;

/// <summary>A track that the relay passes on, or looks for because someone wants it.</summary>
/// <param name="name">The track's name.</param>
/// <param name="options">Says how long it's kept without subscribers.</param>
[SuppressMessage("Design", "CA1001", Justification = "A source without a wait handle and a timer that isn't set have nothing to dispose of.")]
internal sealed class RelayedTrack(TrackName name, RelayOptions options)
{
    /// <summary>In place of a session, stands for those that are still to be asked.</summary>
    public const long Others = 0;

    private readonly Lock _lock = new();
    private TaskCompletionSource<PublishedTrack?> _track = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly List<TrackPublisher> _publishers = [];
    private readonly HashSet<long> _asked = [Others]; // The sessions that haven't answered yet.
    private int _subscribers;
    private bool _isSearched;
    private bool _isClaimed;
    private bool _isUnused;
    private bool _isMalformed;
    private TaskCompletionSource<bool>? _return; // Only while it waits for a publisher.
    private long _lastOfOthers; // When those that have left sent something for the last time.
    private Action<TrackPublisher>? _onUnused;
    private ITimer? _timer;

    public TrackName Name => name;

    /// <summary>Brings together what its publishers send. Null until <see cref="Start"/>.</summary>
    public SubgroupJoiner? Joiner { get; private set; }

    /// <summary>Completes when a publisher has agreed, with what has the subscribers. Null if nobody publishes it.</summary>
    public Task<PublishedTrack?> Track => _track.Task;

    /// <summary>Whether the caller is the one that has to look for a publisher.</summary>
    public bool TrySearch() => !Interlocked.Exchange(ref _isSearched, true);

    /// <summary>Whether a session can be asked for it, which goes on until <see cref="EndAsking"/>. Returns false if that is so already, or if it publishes it.</summary>
    public bool TryAsk(long session)
    {
        lock (_lock)
        {
            return !_publishers.Exists(one => one.Session == session) && _asked.Add(session);
        }
    }

    /// <summary>Notes that a session has answered, or that there are no <see cref="Others"/>. Returns whether no other answer can come.</summary>
    public bool EndAsking(long session)
    {
        lock (_lock)
        {
            _asked.Remove(session);
            return _asked.Count == 0;
        }
    }

    /// <summary>Settles who publishes it first. Only one can do that, and has to call <see cref="Start"/> after it.</summary>
    /// <param name="publisher">Who does. Null if nobody publishes it.</param>
    public bool TryClaim(TrackPublisher? publisher)
    {
        if (Interlocked.Exchange(ref _isClaimed, true))
        {
            return false;
        }

        if (publisher is not null)
        {
            lock (_lock)
            {
                Add(publisher);
            }
        }

        return true;
    }

    /// <summary>Adds another publisher, once the first one has agreed. Returns false if the track is ending, or if the relay doesn't need this one, because it has offered it too.</summary>
    /// <param name="publisher">Who publishes it too.</param>
    /// <param name="largest">The largest object that this one has had. After a wait for a publisher, one that starts over has less than the track, which ends then.</param>
    public bool TryJoin(TrackPublisher publisher, Location? largest = null)
    {
        bool goesOn = Joiner?.Track.Largest is not { } known || largest?.IsAtLeast(known) == true;
        lock (_lock)
        {
            (publisher.Largest, publisher.IsBack) = (largest, _publishers is []);
            bool canJoin = !_isUnused && !_isMalformed
                && (_publishers is [] ? _return is not null && goesOn : !publisher.IsAskedFor || !_publishers.Exists(one => one.Session == publisher.Session));
            if (canJoin)
            {
                Add(publisher);
            }

            EndWaiting(canJoin);
            return canJoin;
        }
    }

    /// <summary>Whether it has lost its publishers, so that the next one has to send what came in between.</summary>
    public bool IsWaiting
    {
        get
        {
            lock (_lock)
            {
                return _return is not null;
            }
        }
    }

    /// <summary>Completes when it has a publisher, or with false when it's over.</summary>
    public Task<bool> WaitForPublisherAsync()
    {
        lock (_lock)
        {
            return _return?.Task ?? Task.FromResult(_publishers is not []);
        }
    }

    /// <summary>Ends the wait, because no publisher has come in time.</summary>
    public void StopWaiting()
    {
        lock (_lock)
        {
            EndWaiting(hasPublisher: false);
        }
    }

    /// <summary>If there are too many publishers, returns the one that was silent the longest. It has to stop.</summary>
    public TrackPublisher? ReplaceSilent()
    {
        lock (_lock)
        {
            TrackPublisher[] staying = [.. _publishers.Where(one => !one.IsReplaced)];
            TrackPublisher? silent = staying.Length > options.MaxPublishersPerTrack ? staying.MinBy(one => one.LastHeard) : null;
            silent?.IsReplaced = true;
            return silent;
        }
    }

    /// <summary>
    /// Notes an object that a publisher has sent, before it's passed on. If only publishers that have restarted are left, the track starts over, because its
    /// subscribers would have to wait until the numbers are as large as before. Others can be behind too, but not for <see cref="RelayOptions.PublisherReturnTime"/>.
    /// </summary>
    /// <param name="publisher">Who has sent it.</param>
    /// <param name="location">Its numbers.</param>
    /// <param name="create">Creates what brings together what comes from here on.</param>
    /// <returns>What has the subscribers so far if it starts over. They have to hear that it has ended. Otherwise null.</returns>
    public SubgroupJoiner? Hear(TrackPublisher publisher, Location location, Func<SubgroupJoiner> create)
    {
        Location? known = Joiner!.Track.Largest;
        lock (_lock)
        {
            publisher.LastHeard = options.Time.GetTimestamp();
            publisher.Largest = publisher.Largest?.IsAtLeast(location) == true ? publisher.Largest : location;
            if (known is not { } newest || options.PublisherReturnTime == TimeSpan.Zero
                || options.Time.GetElapsedTime(_lastOfOthers, publisher.LastHeard) < options.PublisherReturnTime
                || _publishers.Exists(one => one.Largest?.IsAtLeast(newest) == true))
            {
                return null;
            }

            SubgroupJoiner before = Joiner;
            (Joiner, _track) = (create(), new());
            _track.SetResult(Joiner.Track);
            return before;
        }
    }

    /// <summary>Removes a publisher. Returns what the subscribers should hear if it was the last one. If it broke a rule, the others have to stop too.</summary>
    /// <param name="publisher">Who doesn't publish it any more.</param>
    /// <param name="status">Why.</param>
    /// <param name="isLost">Whether its connection was lost. Then the track waits for another publisher if this was the last one, until <see cref="StopWaiting"/>.</param>
    public PublishDoneStatus? Remove(TrackPublisher publisher, PublishDoneStatus status, bool isLost = false)
    {
        TrackPublisher[] others;
        lock (_lock)
        {
            _publishers.Remove(publisher);
            _lastOfOthers = Math.Max(_lastOfOthers, publisher.LastHeard);
            _isMalformed |= status == PublishDoneStatus.MalformedTrack;
            others = [.. _publishers];
            _return = isLost && others is [] && !_isMalformed && !_isUnused ? new(TaskCreationOptions.RunContinuationsAsynchronously) : null;
            WaitIfUnused();
        }

        if (_isMalformed)
        {
            Array.ForEach(others, other => other.Stop());
            status = PublishDoneStatus.MalformedTrack;
        }

        return others is [] ? status : null;
    }

    /// <summary>Lets the subscribers go on.</summary>
    /// <param name="joiner">What has them. Null if nobody publishes it.</param>
    /// <param name="onUnused">
    /// Called for each publisher if it has had no subscribers for a while. Nobody can subscribe to this one then. If one of them has offered it, it's kept without any.
    /// </param>
    public void Start(SubgroupJoiner? joiner, Action<TrackPublisher>? onUnused = null)
    {
        lock (_lock)
        {
            (Joiner, _onUnused) = (joiner, onUnused);
            _publishers.ForEach(first => first.Largest = joiner?.Track.Largest);
            WaitIfUnused();
        }

        _track.SetResult(joiner?.Track);
    }

    /// <summary>Counts a subscriber, until <see cref="Leave"/>. Returns false if the track was given up because it had none.</summary>
    public bool TryEnter()
    {
        lock (_lock)
        {
            _subscribers += _isUnused ? 0 : 1;
            return !_isUnused;
        }
    }

    public void Leave()
    {
        lock (_lock)
        {
            _subscribers--;
            WaitIfUnused();
        }
    }

    private void Add(TrackPublisher publisher)
    {
        publisher.LastHeard = options.Time.GetTimestamp();
        _publishers.Add(publisher);
        WaitIfUnused();
    }

    private void EndWaiting(bool hasPublisher)
    {
        _return?.SetResult(hasPublisher);
        _return = null;
    }

    private void WaitIfUnused()
    {
        if (_subscribers == 0 && _onUnused is not null)
        {
            _timer ??= options.Time.CreateTimer(static self => ((RelayedTrack)self!).GiveUpIfUnused(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            _timer.Change(options.UnusedTrackTime, Timeout.InfiniteTimeSpan); // From the start again, if it has had a subscriber since.
        }
    }

    private void GiveUpIfUnused()
    {
        TrackPublisher[] publishers;
        lock (_lock)
        {
            if (_subscribers > 0 || _isUnused || _publishers is [] || !_publishers.TrueForAll(one => one.IsAskedFor))
            {
                return;
            }

            _isUnused = true;
            publishers = [.. _publishers];
        }

        Array.ForEach(publishers, _onUnused!);
    }
}
