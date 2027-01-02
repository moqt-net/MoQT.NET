using System.Diagnostics.CodeAnalysis;

namespace MoQT.NET;

/// <summary>
/// Sends what an application publishes to one subscriber. Each group has a queue of its own, or one for each subgroup, and by default, they take turns.
/// The track's lock protects everything here but the asynchronous methods.
/// </summary>
[SuppressMessage("Design", "CA1001", Justification = "A timer that isn't set has nothing to dispose of.")]
internal sealed class TrackSubscriber
{
    public const int ObjectCost = 100; // Roughly what an object takes besides its payload, and a stream besides its objects.
    private const int GroupCost = 2 << 10;

    private readonly Dictionary<SubgroupWriter, (GroupQueue Queue, Task Sending)> _groups = [];
    private readonly List<GroupQueue> _turns = []; // Those with objects that wait and aren't on their way. In their order, and the first one can send.
    private readonly TaskCompletionSource<Publication?> _publication = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly PublishedTrack _track;
    private readonly CancellationTokenSource _asking;
    private readonly ITimer _timer;
    private readonly Dictionary<ulong, (int Open, (byte Priority, long Group, ulong Subgroup) Order)> _numbers = []; // Of the subgroups that are open, with the last one's place.
    private readonly Dictionary<ulong, byte> _givenUp = []; // The most important priority that was given up in each open group, by its number.
    private readonly Dictionary<SubgroupWriter, (TaskCompletionSource Started, Task Waiting)> _awaited = []; // Those that later ones wait for.
    private Task _lastStarted = Task.CompletedTask;
    private long _count;
    private TaskCompletionSource? _room;
    private long _waiting;
    private int _largest; // One object can go over the limit, because its group would never arrive if it was given up for the next one.
    private long _taken;
    private long _takenSince;
    private bool _isTiming;
    private bool _isEnding;

    /// <param name="track">What it subscribes to.</param>
    /// <param name="asking">Gives up on its answer, if it hasn't given one yet.</param>
    public TrackSubscriber(PublishedTrack track, CancellationTokenSource asking)
    {
        _track = track;
        _asking = asking;
        _timer = track.Time.CreateTimer(static self => _ = ((TrackSubscriber)self!).CheckAsync(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
    }

    /// <summary>
    /// Someone waits until this has taken more: a writer, or whoever disposes of the track, who also waits for the answer to an offer.
    /// A writer that gave up still counts until there is room again.
    /// </summary>
    private bool HoldsUp => _isEnding ? _waiting > 0 || !_publication.Task.IsCompleted : _room is not null;

    /// <summary>Returns null if there is room for more. Otherwise, the result completes when there is, or when the subscriber is cut off.</summary>
    public Task? WaitForRoom()
    {
        return HasRoom ? null : WaitForChange();
    }

    /// <summary>Completes when half of the room is free, or when the subscriber is cut off. On someone else's track, also when nothing waits in one of its subgroups.</summary>
    public Task WaitForChange()
    {
        if (_room is null)
        {
            _room = new(TaskCreationOptions.RunContinuationsAsynchronously);
            StartTiming();
        }

        return _room.Task;
    }

    /// <summary>Whether a writer can go on without waiting for this.</summary>
    public bool HasRoom => _waiting < _track.MaxSubscriberBuffer;

    /// <summary>Whether at least half of the room is free.</summary>
    public bool IsAhead => _waiting <= _track.MaxSubscriberBuffer / 2;

    /// <summary>Whether more waits than the track allows. The largest object doesn't count, so that any single one can be sent.</summary>
    public bool IsFull => _waiting - _largest >= _track.MaxSubscriberBuffer;

    public bool HasWaiting(SubgroupWriter subgroup) => _groups.TryGetValue(subgroup, out (GroupQueue Queue, Task) open) && open.Queue.Waiting > 0;

    /// <summary>Starts sending what waits by now. Without a publication, all of it is dropped.</summary>
    public void Start(Publication? publication) => _publication.SetResult(publication);

    public void Add(SubgroupWriter subgroup, QueuedObject item)
    {
        if (!_groups.TryGetValue(subgroup, out (GroupQueue Queue, Task) open))
        {
            open = Open(subgroup);
        }

        while (_track.IsLive && IsFull && !open.Queue.GivenUp.IsCompleted)
        {
            GiveUpLeastImportant(open.Queue);
        }

        open.Queue.Waiting++;
        TakeTurns(open.Queue);
        int cost = GetCost(item);
        _largest = Math.Max(_waiting == 0 ? 0 : _largest, cost);
        Take(open.Queue, cost);
        open.Queue.Add(item);
    }

    /// <summary>Returns false if the object couldn't be sent. Before the subscriber has answered, there is nothing to send.</summary>
    public bool TrySend(ObjectDatagram item) =>
        !_publication.Task.IsCompletedSuccessfully || _publication.Task.Result?.TrySend(item) != false;

    /// <summary>From here on, the group itself waits too. Before, an application with many open groups would wait for itself.</summary>
    /// <param name="subgroup">What has ended.</param>
    /// <param name="isComplete">Whether it has all of its objects.</param>
    /// <param name="tellsAnyway">Whether the subscriber also hears of it if it hasn't had an object of this subgroup.</param>
    public void End(SubgroupWriter subgroup, bool isComplete = true, bool tellsAnyway = false)
    {
        if (_groups.TryGetValue(subgroup, out (GroupQueue Queue, Task) open) || tellsAnyway)
        {
            open = open.Queue is null ? Open(subgroup) : open;
            Take(open.Queue, GroupCost);
            open.Queue.End(isComplete);
        }
        else
        {
            StopAwaiting(subgroup);
        }
    }

    /// <summary>Ends all groups. The result completes when all of them have arrived.</summary>
    public Task EndGroups()
    {
        foreach (SubgroupWriter subgroup in _groups.Keys)
        {
            End(subgroup);
        }

        _room?.TrySetResult();
        _isEnding = true;
        StartTiming();
        return Task.WhenAll(_groups.Values.Select(group => group.Sending));
    }

    /// <summary>Returns null if a group can send its next object now. Otherwise, the result completes when it can, or when it was given up.</summary>
    public Task? WaitForTurn(GroupQueue queue)
    {
        if (queue.GivenUp.IsCompleted) // This comes first, because the subscriber may not have answered yet then.
        {
            return null;
        }

        if (_track.GroupScheduling == GroupScheduling.SideBySide || _publication.Task.Result is null or { WantsNewestFirst: true })
        {
            return queue.Earlier.IsCompleted ? null : queue.Earlier; // Without turns, this is what makes a later group get a later stream.
        }

        if (_turns[0] == queue)
        {
            return null;
        }

        queue.Turn = new(TaskCreationOptions.RunContinuationsAsynchronously);
        return queue.Turn.Task;
    }

    /// <summary>
    /// An object takes its last write. If nothing else waits in its group, the next one can start: short groups would be slow if each waited until
    /// the one before it has arrived, and small objects would leave in a packet each.
    /// </summary>
    public void OnWriting(GroupQueue queue)
    {
        if (queue.Waiting == 1)
        {
            PassTurn(queue);
        }
    }

    public void OnSent(GroupQueue queue, QueuedObject item)
    {
        Free(queue, GetCost(item));
        if (--queue.Waiting == 0)
        {
            PassTurn(queue);
            if (_track.IsForwarded)
            {
                ReportRoom();
            }
        }
    }

    public void OnSent(SubgroupWriter subgroup)
    {
        if (_groups.Remove(subgroup, out (GroupQueue Queue, Task) sent))
        {
            Free(sent.Queue, GroupCost);
            if (_givenUp.Count > 0 && !_groups.Keys.Any(other => other.Group.Id == subgroup.Group.Id))
            {
                _givenUp.Remove(subgroup.Group.Id);
            }

            (int open, (byte, long, ulong) order) = _numbers[subgroup.Id];
            if (open == 1)
            {
                _numbers.Remove(subgroup.Id);
            }
            else
            {
                _numbers[subgroup.Id] = (open - 1, order);
            }
        }
    }

    /// <summary>The subscriber has taken this many more bytes.</summary>
    public void OnTaken(int length)
    {
        _taken += length;
        if (_taken >= _track.MinSubscriberBytes)
        {
            StartTiming();
        }
    }

    /// <summary>Whether it has held someone up and taken too little for too long. If it isn't that long yet, this looks again later.</summary>
    public bool IsStuck()
    {
        TimeSpan left = _track.SubscriberTimeout - _track.Time.GetElapsedTime(_takenSince);
        _isTiming = HoldsUp && left > TimeSpan.Zero;
        if (_isTiming)
        {
            _timer.Change(left, Timeout.InfiniteTimeSpan);
        }

        return HoldsUp && !_isTiming;
    }

    /// <summary>Ends the subscription, or withdraws the offer if there's no answer yet.</summary>
    public async Task CutOffAsync()
    {
        try
        {
            await _asking.CancelAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            // It has answered.
        }

        if (await _publication.Task.ConfigureAwait(false) is { } publication)
        {
            await publication.EndAsync(PublishDoneStatus.TooFarBehind, "Data has waited for too long.").ConfigureAwait(false);
        }
    }

    private (GroupQueue Queue, Task Sending) Open(SubgroupWriter subgroup)
    {
        GroupQueue queue = new(_track.Time);
        Task[] late = [.. _track.FindEarlier(subgroup).Where(other => !_groups.ContainsKey(other)).Select(WaitForStart)];
        Task[] held = [.. _groups.Where(open => open.Key.Arrival < subgroup.Arrival && open.Key.Id == subgroup.Id).Select(open => open.Value.Queue.Released.Task).Where(released => !released.IsCompleted)];
        if (late is [] && held is [])
        {
            Release(subgroup, queue);
        }

        (GroupQueue, Task) open = _groups[subgroup] = (queue, SendAsync(subgroup, queue, Task.WhenAll(late), Task.WhenAll(held)));
        if (_givenUp.TryGetValue(subgroup.Group.Id, out byte priority) && subgroup.Priority > priority)
        {
            GiveUp(queue);
        }

        return open;
    }

    /// <summary>Completes when a subgroup of which nothing has come for this subscriber has its place, has ended or is too late. The time starts only once.</summary>
    private Task WaitForStart(SubgroupWriter subgroup)
    {
        if (!_awaited.TryGetValue(subgroup, out (TaskCompletionSource Started, Task Waiting) awaited))
        {
            awaited.Started = new(TaskCreationOptions.RunContinuationsAsynchronously);
            awaited.Waiting = WaitAsync(awaited.Started.Task);
            _awaited[subgroup] = awaited;
        }

        return awaited.Waiting;

        async Task WaitAsync(Task started) =>
            await started.WaitAsync(_track.ReorderingTimeout, _track.Time).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    private void StopAwaiting(SubgroupWriter subgroup)
    {
        if (_awaited.Remove(subgroup, out (TaskCompletionSource Started, Task) awaited))
        {
            awaited.Started.SetResult();
        }
    }

    /// <summary>Puts a queue in its place among the others. Nothing of it is sent before this.</summary>
    public void Release(SubgroupWriter subgroup, GroupQueue queue)
    {
        (queue.Order, queue.Number, queue.Earlier) = (FindPlace(subgroup), _count++, _lastStarted);
        _lastStarted = queue.Started;
        queue.Released.SetResult();
        TakeTurns(queue);
        StopAwaiting(subgroup);
    }

    private void TakeTurns(GroupQueue queue)
    {
        if (queue.Waiting > 0 && queue.Released.Task.IsCompleted && !queue.GivenUp.IsCompleted && !queue.TakesTurns)
        {
            queue.TakesTurns = true;
            int index = _turns.Count;
            while (index > 0 && (_turns[index - 1].Order, _turns[index - 1].Number).CompareTo((queue.Order, queue.Number)) > 0)
            {
                index--;
            }

            _turns.Insert(index, queue);
        }
    }

    private async Task CheckAsync() => await _track.CutOffIfStuckAsync(this).ConfigureAwait(false);

    private void StartTiming()
    {
        (_taken, _takenSince) = (0, _track.Time.GetTimestamp());
        if (!_isTiming)
        {
            _isTiming = true;
            _timer.Change(_track.SubscriberTimeout, Timeout.InfiniteTimeSpan); // Once is enough, because it looks again when it goes off.
        }
    }

    /// <summary>
    /// Section "Scheduling Algorithm": the priority counts first, then the group, and then the subgroup. But of those with the same subgroup number, one that
    /// was started later never goes first. A subscriber can read them one after another, and would wait for the earlier one while that waits for its turn.
    /// </summary>
    private (byte Priority, long Group, ulong Subgroup) FindPlace(SubgroupWriter subgroup)
    {
        (byte, long, ulong) order = (subgroup.Priority, subgroup.Group.Order!.Value, subgroup.Id);
        if (_numbers.TryGetValue(subgroup.Id, out (int Open, (byte, long, ulong) Order) earlier) && order.CompareTo(earlier.Order) < 0)
        {
            order = earlier.Order;
        }

        _numbers[subgroup.Id] = (earlier.Open + 1, order);
        return order;
    }

    /// <summary>A group that was given up doesn't take any room, because what still comes of it is dropped at once.</summary>
    private void Take(GroupQueue queue, int cost)
    {
        if (!queue.GivenUp.IsCompleted)
        {
            queue.Cost += cost;
            _waiting += cost;
        }
    }

    /// <summary>
    /// Makes room by giving up the rest of a subgroup: the least important one, or the oldest of those. The less important ones of its group go with it,
    /// because they usually need it.
    /// </summary>
    /// <param name="next">What is about to get an object. It counts too, or an object that matters less could take the place of one that matters more.</param>
    private void GiveUpLeastImportant(GroupQueue next)
    {
        SubgroupWriter least = _groups.Where(open => open.Value.Queue.Cost > 0 || open.Value.Queue == next).Select(open => open.Key)
            .MinBy(subgroup => (-subgroup.Priority, subgroup.Group.Id, ulong.MaxValue - subgroup.Id))!;
        GiveUp(_groups[least].Queue);
        _givenUp[least.Group.Id] = Math.Min(least.Priority, _givenUp.GetValueOrDefault(least.Group.Id, byte.MaxValue));
        foreach ((SubgroupWriter subgroup, (GroupQueue queue, _)) in _groups)
        {
            if (subgroup.Group.Id == least.Group.Id && subgroup.Priority > least.Priority)
            {
                GiveUp(queue);
            }
        }
    }

    private static int GetCost(QueuedObject item) => ObjectCost + item.Payload.Length + item.Properties.Length;

    private void GiveUp(GroupQueue queue)
    {
        _waiting -= queue.Cost;
        queue.Cost = 0;
        queue.GiveUp();
        queue.Turn?.TrySetResult();
        PassTurn(queue);
    }

    private void PassTurn(GroupQueue queue)
    {
        queue.TakesTurns = false;
        _turns.Remove(queue);
        _turns.FirstOrDefault()?.Turn?.TrySetResult();
    }

    private void Free(GroupQueue queue, int cost)
    {
        if (queue.GivenUp.IsCompleted)
        {
            return;
        }

        queue.Cost -= cost;
        _waiting -= cost;
        OnTaken(cost);
        if (IsAhead)
        {
            ReportRoom(); // Not at the first gap, so that a writer that's faster doesn't have to wait for each object.
        }
    }

    private void ReportRoom()
    {
        _room?.TrySetResult();
        _room = null;
    }

    /// <summary>Tells the subscriber that the track is over, and waits until it knows.</summary>
    /// <param name="arriving">What <see cref="EndGroups"/> returned. Ending the subscription any earlier would reset the groups.</param>
    /// <param name="status">Why it's over.</param>
    /// <param name="reason">Why, for people.</param>
    public async Task EndAsync(Task arriving, PublishDoneStatus status, string reason)
    {
        await arriving.ConfigureAwait(false);
        if (await _publication.Task.ConfigureAwait(false) is { } publication)
        {
            if (status != PublishDoneStatus.MalformedTrack)
            {
                await publication.FillOpened.ConfigureAwait(false); // PUBLISH_DONE has the number of streams, so none can open after it.
            }

            await publication.EndAsync(status, reason).ConfigureAwait(false);
            await publication.Ended.ConfigureAwait(false);
        }
    }

    private async Task SendAsync(SubgroupWriter subgroup, GroupQueue queue, Task late, Task held)
    {
        await Task.WhenAny(_publication.Task, queue.GivenUp).ConfigureAwait(false);
        Publication? publication = queue.GivenUp.IsCompleted ? null : await _publication.Task.ConfigureAwait(false);
        if (!queue.Released.Task.IsCompleted)
        {
            await (publication?.Timeouts.IsLive == false ? Task.WhenAll(late, held) : held).ConfigureAwait(false); // A live one goes on with the newer group.
            _track.Release(this, subgroup, queue);
        }

        await queue.SendAsync(
            first => publication?.OpenSubgroup(
                subgroup.Group.Id, subgroup.Id, subgroup.Priority, subgroup.Original?.HasProperties == true, first?.StartsSubgroup == true, subgroup.EndsGroup || first is null, onPartSent: length => _track.OnPartSent(this, length)),
            item => _track.OnSent(this, queue, item),
            () => _track.WaitForTurn(this, queue),
            () => _track.OnWriting(this, queue)).ConfigureAwait(false);
        _track.OnSent(this, subgroup);
    }
}
