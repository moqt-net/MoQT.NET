using System.Diagnostics.CodeAnalysis;

namespace MoQT.NET.Relay;

/// <summary>One of the sessions that publish a track at the relay.</summary>
/// <param name="session">The session's number in the logs.</param>
/// <param name="isAskedFor">Whether the relay has asked it for the track. Otherwise, it has offered it.</param>
[SuppressMessage("Design", "CA1001", Justification = "A source without a wait handle or a timer has nothing to dispose of.")]
internal sealed class TrackPublisher(long session, bool isAskedFor)
{
    private readonly CancellationTokenSource _stopping = new();

    public long Session => session;

    public bool IsAskedFor => isAskedFor;

    /// <summary>Cancelled when the relay doesn't want the track from it any more.</summary>
    public CancellationToken Stopped => _stopping.Token;

    /// <summary>Whether the track had lost its publishers before this one came.</summary>
    public bool IsBack { get; set; }

    /// <summary>The largest object that it has had.</summary>
    public Location? Largest { get; set; }

    /// <summary>When it last sent something, or when it was added.</summary>
    public long LastHeard { get; set; }

    /// <summary>Whether another one has taken its place. It can take a moment until it has stopped.</summary>
    public bool IsReplaced { get; set; }

    public void Stop() => _stopping.Cancel();
}
