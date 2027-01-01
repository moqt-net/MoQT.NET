using System.Diagnostics.CodeAnalysis;

namespace MoQT.NET.Relay;

/// <summary>A track that the relay passes on, or looks for because someone wants it.</summary>
/// <param name="name">The track's name.</param>
[SuppressMessage("Design", "CA1001", Justification = "A source without a timer or a wait handle has nothing to dispose of.")]
internal sealed class RelayedTrack(TrackName name)
{
    private readonly TaskCompletionSource<PublishedTrack?> _track = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _claimed = new();
    private bool _isSearched;
    private bool _isClaimed;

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
    public void Start(PublishedTrack? track) => _track.SetResult(track);
}
