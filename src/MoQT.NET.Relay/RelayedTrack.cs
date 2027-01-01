using System.Diagnostics.CodeAnalysis;

namespace MoQT.NET.Relay;

/// <summary>A track that the relay passes on, or looks for because someone wants it.</summary>
/// <param name="name">The track's name.</param>
/// <param name="options">Says how long it's kept without subscribers.</param>
[SuppressMessage("Design", "CA1001", Justification = "A source without a wait handle and a timer that isn't set have nothing to dispose of.")]
internal sealed class RelayedTrack(TrackName name, RelayOptions options)
{
    private readonly Lock _lock = new();
    private readonly TaskCompletionSource<PublishedTrack?> _track = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _claimed = new();
    private int _subscribers;
    private bool _isSearched;
    private bool _isClaimed;
    private bool _isUnused;
    private Action? _onUnused;
    private ITimer? _timer;

    public TrackName Name => name;

    /// <summary>Completes when its publisher has agreed, with what has the subscribers. Null if nobody publishes it.</summary>
    public Task<PublishedTrack?> Track => _track.Task;

    /// <summary>Cancelled when it's settled who publishes it, so that nobody has to look for it any more.</summary>
    public CancellationToken Claimed => _claimed.Token;

    /// <summary>Whether the caller is the one that has to look for a publisher.</summary>
    public bool TrySearch() => !Interlocked.Exchange(ref _isSearched, true);

    /// <summary>Settles who publishes it. Only the first one can do that, and has to call <see cref="Start"/> after it.</summary>
    public bool TryClaim()
    {
        if (Interlocked.Exchange(ref _isClaimed, true))
        {
            return false;
        }

        _claimed.Cancel();
        return true;
    }

    /// <summary>Lets the subscribers go on.</summary>
    /// <param name="track">What has them. Null if nobody publishes it.</param>
    /// <param name="onUnused">Called once if it has had no subscribers for a while. Nobody can subscribe to this one then. Null if it's kept without any.</param>
    public void Start(PublishedTrack? track, Action? onUnused = null)
    {
        lock (_lock)
        {
            _onUnused = onUnused;
            WaitIfUnused();
        }

        _track.SetResult(track);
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
        lock (_lock)
        {
            if (_subscribers > 0 || _isUnused)
            {
                return;
            }

            _isUnused = true;
        }

        _onUnused!();
    }
}
