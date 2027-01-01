using System.Collections.Concurrent;

namespace MoQT.NET.Relay;

/// <summary>What the sessions with the same <see cref="RelayPass.Scope"/> share.</summary>
/// <param name="name">What they have in common.</param>
internal sealed class RelayScope(string name)
{
    private readonly Lock _lock = new();
    private readonly List<(TrackName Namespace, Visit Publisher)> _announced = []; // The same one can be there several times.

    public string Name => name;

    /// <summary>The tracks that are being published or looked for.</summary>
    public ConcurrentDictionary<TrackName, RelayedTrack> Tracks { get; } = new();

    /// <summary>The namespaces that are announced.</summary>
    public PublishedNamespaces Namespaces { get; } = new();

    /// <summary>How many sessions use this. The relay's lock protects it.</summary>
    public int Sessions { get; set; }

    public void Announce(TrackName name, Visit publisher)
    {
        lock (_lock)
        {
            _announced.Add((name, publisher));
            Namespaces.Add(name);
        }
    }

    /// <summary>Section "Publishing Namespaces": "The namespace remains published until all of them are withdrawn."</summary>
    public void Withdraw(TrackName name, Visit publisher)
    {
        lock (_lock)
        {
            _announced.Remove((name, publisher));
            if (!_announced.Exists(one => one.Namespace == name))
            {
                Namespaces.Remove(name);
            }
        }
    }

    /// <summary>Returns the sessions that can have a track. Those that have announced more of its namespace come first, and of these the latest.</summary>
    public Visit[] FindPublishers(TrackName track)
    {
        lock (_lock)
        {
            return [.. _announced.Where(one => track.IsIn(one.Namespace)).Reverse().OrderByDescending(one => one.Namespace.Namespace.Count).Select(one => one.Publisher).Distinct()];
        }
    }
}
