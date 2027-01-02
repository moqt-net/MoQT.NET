using System.Collections.Concurrent;

namespace MoQT.NET.Relay;

/// <summary>What the sessions with the same <see cref="RelayPass.Scope"/> share.</summary>
/// <param name="name">What they have in common.</param>
internal sealed class RelayScope(string name)
{
    private readonly Lock _lock = new();
    private readonly List<Announced> _announced = []; // The same one can be there several times.

    public string Name => name;

    /// <summary>The tracks that are being published or looked for.</summary>
    public ConcurrentDictionary<TrackName, RelayedTrack> Tracks { get; } = new();

    /// <summary>The namespaces that are announced.</summary>
    public PublishedNamespaces Namespaces { get; } = new();

    /// <summary>How many sessions use this. The relay's lock protects it.</summary>
    public int Sessions { get; set; }

    public Announced Announce(TrackName name, Visit publisher)
    {
        var announced = new Announced(name, publisher);
        lock (_lock)
        {
            _announced.Add(announced);
            Namespaces.Add(name);
        }

        return announced;
    }

    /// <summary>
    /// Keeps a namespace whose publisher was lost, until <see cref="Withdraw"/>. The result completes then, which is at once if another one has announced it since,
    /// because that can be the same publisher.
    /// </summary>
    public Task Lose(Announced announced)
    {
        lock (_lock)
        {
            announced.IsLost = true;
            if (_announced.FindLast(one => one.Namespace == announced.Namespace) is { IsLost: false })
            {
                Withdraw(announced);
            }
        }

        return announced.Over;
    }

    /// <summary>Withdraws a namespace for those who have lost it, because a publisher has announced it and was asked for all that someone waits for.</summary>
    public void Replace(TrackName name)
    {
        lock (_lock)
        {
            _announced.FindAll(one => one.IsLost && one.Namespace == name).ForEach(Withdraw);
        }
    }

    /// <summary>Completes when no lost publisher can come back with a track any more.</summary>
    public Task WaitForLostAsync(TrackName track)
    {
        lock (_lock)
        {
            return Task.WhenAll(_announced.Where(one => one.IsLost && track.IsIn(one.Namespace)).Select(one => one.Over));
        }
    }

    /// <summary>Section "Publishing Namespaces": "The namespace remains published until all of them are withdrawn."</summary>
    public void Withdraw(Announced announced)
    {
        lock (_lock)
        {
            if (_announced.Remove(announced) && !_announced.Exists(one => one.Namespace == announced.Namespace))
            {
                Namespaces.Remove(announced.Namespace);
            }
        }

        announced.End();
    }

    /// <summary>Returns the sessions that can have a track. The same one can be there several times.</summary>
    public Visit[] FindPublishers(TrackName track)
    {
        lock (_lock)
        {
            return [.. _announced.Where(one => track.IsIn(one.Namespace)).Select(one => one.Publisher)];
        }
    }

    /// <summary>A namespace that a session has announced.</summary>
    internal sealed class Announced(TrackName name, Visit publisher)
    {
        private readonly TaskCompletionSource _over = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TrackName Namespace => name;

        public Visit Publisher => publisher;

        public Task Over => _over.Task;

        /// <summary>Whether its publisher was lost, but can come back.</summary>
        public bool IsLost { get; set; }

        public void End() => _over.TrySetResult();
    }
}
