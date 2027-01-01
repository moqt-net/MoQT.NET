namespace MoQT.NET;

/// <summary>The newest group of a track, so that someone can start at its beginning later. The track's lock protects this.</summary>
/// <param name="release">Gets each object that isn't kept any more.</param>
internal sealed class KeptGroup(Action<QueuedObject> release)
{
    private readonly SortedList<ulong, KeptObject> _objects = [];
    private long _size;

    /// <summary>How large it can be. With 0, nothing is kept.</summary>
    public int MaxSize { get; set; }

    public ulong Id { get; private set; }

    /// <summary>Whether the last object here is known to be the last one of the group.</summary>
    public bool HasEnd { get; set; }

    /// <summary>The subgroup that has the last object of the group, once that's known.</summary>
    public SubgroupWriter? Last { get; set; }

    /// <summary>In the order of their numbers.</summary>
    public IList<KeptObject> Objects => _objects.Values;

    /// <summary>Makes room for an object, and drops the older group. Returns false if the object isn't to be kept.</summary>
    /// <param name="location">Where the object is.</param>
    /// <param name="size">How much it counts for.</param>
    public bool TryReserve(Location location, int size)
    {
        if (location.Group < Id)
        {
            return false;
        }

        if (location.Group > Id)
        {
            Clear();
            (Id, _size, HasEnd, Last) = (location.Group, 0, false, null);
        }

        if (_objects.ContainsKey(location.Object))
        {
            return false;
        }

        _size += size;
        if (_size > MaxSize)
        {
            Clear(); // Without its beginning, the rest of the group is no use. Its size stays, so that nothing more of it is kept.
            return false;
        }

        return true;
    }

    /// <summary>Keeps an object that <see cref="TryReserve"/> has made room for.</summary>
    public void Add(KeptObject item) => _objects.Add(item.Item.Id, item);

    public void Clear()
    {
        foreach (KeptObject kept in _objects.Values)
        {
            release(kept.Item);
        }

        _objects.Clear();
    }
}
