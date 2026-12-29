namespace MoQT.NET;

/// <summary>
/// Sends what an application publishes to one subscriber. Each group has a queue of its own, so that one doesn't hold up the next.
/// The track's lock protects everything here but <see cref="SendAsync"/>.
/// </summary>
internal sealed class TrackSubscriber(PublishedTrack track)
{
    private const int MaxWaiting = 8 << 20; // 8 MiB is a few seconds of good video. Subscribers of one track share the memory.
    private const int ObjectCost = 100; // Roughly what an object takes besides its payload, and a group besides its objects.
    private const int GroupCost = 2 << 10;

    private readonly Dictionary<GroupWriter, (GroupQueue Queue, Task Sending)> _groups = [];
    private readonly TaskCompletionSource<Publication?> _publication = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private TaskCompletionSource? _room;
    private long _waiting;

    /// <summary>Completes when there is room for more, or null if there is some now.</summary>
    public Task? Room => _waiting < MaxWaiting ? null : (_room ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;

    /// <summary>Starts sending what waits by now. Without a publication, all of it is dropped.</summary>
    public void Start(Publication? publication) => _publication.SetResult(publication);

    public void Add(GroupWriter group, QueuedObject item)
    {
        if (!_groups.TryGetValue(group, out (GroupQueue Queue, Task) open))
        {
            var queue = new GroupQueue();
            open = _groups[group] = (queue, SendAsync(group, queue));
        }

        _waiting += ObjectCost + item.Payload.Length;
        open.Queue.Add(item);
    }

    /// <summary>From here on, the group itself waits too. Before, an application with many open groups would wait for itself.</summary>
    public void End(GroupWriter group)
    {
        if (_groups.TryGetValue(group, out (GroupQueue Queue, Task) open))
        {
            _waiting += GroupCost;
            open.Queue.End();
        }
    }

    /// <summary>Ends all groups. The result completes when all of them have arrived.</summary>
    public Task EndGroups()
    {
        foreach (GroupWriter group in _groups.Keys)
        {
            End(group);
        }

        _room?.TrySetResult();
        return Task.WhenAll(_groups.Values.Select(group => group.Sending));
    }

    public void OnSent(QueuedObject item) => Free(ObjectCost + item.Payload.Length);

    public void OnSent(GroupWriter group)
    {
        _groups.Remove(group);
        Free(GroupCost);
    }

    private void Free(int cost)
    {
        _waiting -= cost;
        if (_waiting <= MaxWaiting / 2)
        {
            _room?.TrySetResult(); // Not at the first gap, so that a writer that's faster doesn't have to wait for each object.
            _room = null;
        }
    }

    /// <summary>Tells the subscriber that the track is over, and waits until it knows.</summary>
    /// <param name="arriving">What <see cref="EndGroups"/> returned. Ending the subscription any earlier would reset the groups.</param>
    public async Task EndAsync(Task arriving)
    {
        await arriving.ConfigureAwait(false);
        if (await _publication.Task.ConfigureAwait(false) is { } publication)
        {
            await publication.EndAsync(PublishDoneStatus.TrackEnded, "").ConfigureAwait(false);
            await publication.Ended.ConfigureAwait(false);
        }
    }

    private async Task SendAsync(GroupWriter group, GroupQueue queue)
    {
        Publication? publication = await _publication.Task.ConfigureAwait(false);
        await queue.SendAsync(
            first => publication?.OpenSubgroup(group.Id, priority: track.Priority, startsSubgroup: first.Id == 0, endsGroup: true),
            item => track.OnSent(this, item)).ConfigureAwait(false);
        track.OnSent(this, group);
    }
}
