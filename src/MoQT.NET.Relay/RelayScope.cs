using System.Collections.Concurrent;

namespace MoQT.NET.Relay;

/// <summary>What the sessions with the same <see cref="RelayPass.Scope"/> share.</summary>
/// <param name="name">What they have in common.</param>
internal sealed class RelayScope(string name)
{
    private readonly Lock _lock = new();
    private readonly Dictionary<TrackName, int> _announced = []; // How many times each namespace is announced now.

    public string Name => name;

    /// <summary>The tracks that are being published.</summary>
    public ConcurrentDictionary<TrackName, RelayedTrack> Tracks { get; } = new();

    /// <summary>The namespaces that are announced.</summary>
    public PublishedNamespaces Namespaces { get; } = new();

    /// <summary>How many sessions use this. The relay's lock protects it.</summary>
    public int Sessions { get; set; }

    public void Announce(TrackName name)
    {
        lock (_lock)
        {
            _announced[name] = _announced.GetValueOrDefault(name) + 1;
            Namespaces.Add(name);
        }
    }

    /// <summary>Section "Publishing Namespaces": "The namespace remains published until all of them are withdrawn."</summary>
    public void Withdraw(TrackName name)
    {
        lock (_lock)
        {
            if (--_announced[name] == 0)
            {
                _announced.Remove(name);
                Namespaces.Remove(name);
            }
        }
    }
}
