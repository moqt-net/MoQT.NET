namespace MoQT.NET;

/// <summary>
/// The namespaces that the other side can find if it asks which ones there are, like "cameras" and "garden" for all tracks in them.
/// Any number of sessions can use the same list. It can change at any time and from any thread, and whoever has asked learns of it.
/// </summary>
public sealed class PublishedNamespaces
{
    private readonly Lock _lock = new();
    private readonly HashSet<TrackName> _names = []; // The names of tracks without a name.
    private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Adds a namespace. Returns false if it's there already.</summary>
    /// <param name="namespaceFields">Its fields, as in <see cref="TrackName"/>. The first can't be ".session", which the drafts keep for themselves.</param>
    public bool Add(params string[] namespaceFields)
    {
        var name = new TrackName(namespaceFields, "");
        name.ThrowIfSessionLevel(nameof(namespaceFields));
        return Add(name);
    }

    /// <summary>Removes a namespace, because no new subscriptions to its tracks are wanted. The ones that run go on. Returns false if it isn't there.</summary>
    /// <param name="namespaceFields">Its fields, as in <see cref="TrackName"/>.</param>
    public bool Remove(params string[] namespaceFields)
    {
        return Remove(new TrackName(namespaceFields, ""));
    }

    internal bool Add(TrackName name) => Change(names => names.Add(name));

    internal bool Remove(TrackName name) => Change(names => names.Remove(name));

    /// <summary>Returns the namespaces with this prefix, and what completes at the next change of any.</summary>
    internal (HashSet<TrackName> Names, Task Changed) Find(TrackName prefix)
    {
        lock (_lock)
        {
            return ([.. _names.Where(name => name.IsIn(prefix))], _changed.Task);
        }
    }

    private bool Change(Func<HashSet<TrackName>, bool> change)
    {
        lock (_lock)
        {
            if (!change(_names))
            {
                return false;
            }

            _changed.SetResult();
            _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
            return true;
        }
    }
}
