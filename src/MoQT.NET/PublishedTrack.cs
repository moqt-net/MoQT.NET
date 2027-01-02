namespace MoQT.NET;

/// <summary>
/// A track that this side publishes. It can have any number of subscribers, in one session or in many, and all of them get the same objects.
/// Several threads can use it at once.
/// </summary>
/// <remarks>
/// Its groups are numbered from the clock's milliseconds, so that the numbers still go up after a restart.
/// They can repeat if the clock was set back, or if the track had more than 1000 groups a second.
/// </remarks>
public sealed class PublishedTrack : IAsyncDisposable
{
    private readonly Lock _lock = new();
    private readonly List<SubgroupWriter> _forwarded = []; // Those of someone else's track that haven't ended.
    private long _arrivals;
    private readonly Delivery _delivery;
    private readonly byte[]? _properties; // Someone else's.
    private readonly List<TrackSubscriber> _subscribers = [];
    private readonly Stack<QueuedObject> _idle = [];
    private ulong _nextGroup = (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(); // Section "Group IDs": they go up, also after a restart.
    private long _nextOrder;
    private Location? _largest;
    private TaskCompletionSource? _missed;
    private ulong _missedGroup;
    private bool _isOver;

    /// <param name="name">The track's name. Its namespace can't start with ".session", which the drafts keep for themselves.</param>
    /// <param name="delivery">What happens to the track's data when a subscriber is slow. Without this, everything arrives.</param>
    public PublishedTrack(TrackName name, Delivery? delivery = null)
    {
        ArgumentNullException.ThrowIfNull(name);
        name.ThrowIfSessionLevel(nameof(name));
        Name = name;
        _delivery = delivery ?? Delivery.Complete;
        NewestGroup = new(Release);
        IsLive = _delivery.IsLive;
    }

    /// <summary>
    /// A track of someone else, which this side passes on. What is sent keeps the numbers and properties that its publisher gave it.
    /// A complete track goes as fast as its fastest subscriber. One that is too far behind that loses the track, because it would hold up the others.
    /// </summary>
    /// <param name="name">The track's name.</param>
    /// <param name="properties">The track's own properties, as they came.</param>
    /// <param name="largest">The largest object that it has had.</param>
    internal PublishedTrack(TrackName name, byte[] properties, Location? largest)
        : this(name)
    {
        (_properties, _largest, IsLive) = (properties, largest, new DeliveryTimeouts(properties, new()).IsLive);
        Priority = (byte)Math.Min(byte.MaxValue, new MessageReader(properties).FindNumber(PropertyType.DefaultPublisherPriority) ?? Priority);
        if (new MessageReader(properties).FindNumber(PropertyType.DefaultPublisherGroupOrder) == (ulong)GroupOrder.Descending)
        {
            GroupScheduling = GroupScheduling.SideBySide; // As for a subscriber that asks for the newest group first.
        }
    }

    /// <summary>Whether it's someone else's track, which this side passes on.</summary>
    internal bool IsForwarded => _properties is not null;

    /// <summary>The track's name.</summary>
    public TrackName Name { get; }

    /// <summary>
    /// 0 is sent first and 255 last, compared with the other tracks of a session. Without a choice, it's 128.
    /// If the others leave nothing for a complete track for its <see cref="SubscriberTimeout"/>, it can lose its subscribers, because they seem to take too little.
    /// </summary>
    public byte Priority { get; init; } = Publication.DefaultPriority;

    /// <summary>What is sent first when several of its groups wait. The default is <see cref="GroupScheduling.OldestFirst"/>.</summary>
    /// <remarks>
    /// The oldest group is the one whose first object was written first. A subscriber can ask for the newest group first.
    /// That isn't possible yet, so it gets them <see cref="GroupScheduling.SideBySide"/>.
    /// </remarks>
    public GroupScheduling GroupScheduling
    {
        get;
        init => field = Enum.IsDefined(value) ? value : throw new ArgumentOutOfRangeException(nameof(value), value, message: null);
    }

    /// <summary>The largest object that it has had.</summary>
    internal Location? Largest
    {
        get
        {
            lock (_lock)
            {
                return _largest;
            }
        }
    }

    /// <summary>Whether anyone gets the track now, or has been offered it. Without anyone, an application doesn't have to make its objects.</summary>
    public bool HasSubscribers
    {
        get
        {
            lock (_lock)
            {
                return _subscribers.Count > 0;
            }
        }
    }

    /// <summary>
    /// How much can wait for one subscriber, from 1 byte. After that, writing to a complete track waits, and a live one skips the subscriber's oldest group.
    /// If its groups have subgroups, it skips the least important one, or the oldest of those, and with it the less important ones of the same group.
    /// The default is 8 MiB, which is a few seconds of good video. Each object and each group counts for a little more than its bytes.
    /// One object can go over it.
    /// </summary>
    public int MaxSubscriberBuffer
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            field = value;
        }
    } = 8 << 20;

    /// <summary>
    /// How long a subscriber that makes a writer or the end of the track wait can take less than <see cref="MinSubscriberBytes"/> before its subscription is ended.
    /// The default is 10 seconds. It can be a millisecond to about 24 days, or <see cref="Timeout.InfiniteTimeSpan"/>, with which one subscriber can hold up the track for ever.
    /// </summary>
    public TimeSpan SubscriberTimeout
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeInfinite: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How much such a subscriber has to take in each <see cref="SubscriberTimeout"/>, from 1 byte. The default is 64 KiB, which is about 50 kbit/s.
    /// Data goes out in parts of up to 64 KiB, and one only counts when all of it has arrived.
    /// </summary>
    public int MinSubscriberBytes
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            field = value;
        }
    } = SubgroupStream.MaxPartLength;

    /// <summary>For how many objects the track keeps the memory, to use it again. The default is 16, and with 0 each object gets new memory.</summary>
    public int MaxRetainedBuffers
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            field = value;
        }
    } = 16;

    /// <summary>The largest object whose memory is kept, in bytes. The default is 1 MiB, so that a track keeps 16 MiB at most.</summary>
    public int MaxRetainedBufferSize
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            field = value;
        }
    } = 1 << 20;

    /// <summary>
    /// How large a group can be to be kept until the next one starts, in bytes, so that a new subscriber can ask for its beginning. A larger one isn't kept at all.
    /// The default is 0, which keeps nothing. Each object counts for a little more than its bytes.
    /// </summary>
    public int MaxNewestGroupSize
    {
        get => NewestGroup.MaxSize;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            NewestGroup.MaxSize = value;
        }
    }

    /// <summary>What is kept. The lock protects this.</summary>
    internal KeptGroup NewestGroup { get; }

    /// <summary>What its limits are measured with.</summary>
    internal TimeProvider Time { get; init; } = TimeProvider.System;

    /// <summary>How long a stream of someone else's track waits for an earlier one, so that they keep their order.</summary>
    internal TimeSpan ReorderingTimeout { get; init; }

    internal bool IsLive { get; }

    /// <summary>Starts the next group. A subscriber can start with any group, so its objects shouldn't need those of an earlier one.</summary>
    public GroupWriter StartGroup()
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_isOver, this);
            return new(this, _nextGroup++);
        }
    }

    /// <summary>
    /// Sends an object in a datagram to everyone who has subscribed by now. It can get lost, and it's a group of its own.
    /// This suits small things that are soon out of date, like a position in a game.
    /// </summary>
    /// <param name="payload">The object's bytes. Datagrams hold about 1100 on most networks.</param>
    /// <returns>
    /// False if it's too long for a subscriber or wasn't sent to one for another reason. The others get it anyway.
    /// That's no reason to send it again, because for a subscriber that has paused the track, this is false each time.
    /// </returns>
    public bool TrySendDatagram(ReadOnlyMemory<byte> payload)
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_isOver, this);
            return TrySend(new(TrackAlias: 0, _nextGroup++, ObjectId: 0, Priority: null, payload, EndsGroup: true));
        }
    }

    /// <summary>Sends someone else's object in a datagram. Returns false if a subscriber won't get it, or if the track is over, because it can arrive after that.</summary>
    internal bool TrySend(ObjectDatagram item)
    {
        lock (_lock)
        {
            if (_isOver)
            {
                return false;
            }

            var location = new Location(item.GroupId, item.ObjectId);
            Count(location);
            if (NewestGroup.TryReserve(location, item.Payload.Length + item.Properties.Length + TrackSubscriber.ObjectCost))
            {
                QueuedObject copy = Copy(item.ObjectId, item.Payload.Span, item.Properties.Span, item.Status, uses: 1);
                NewestGroup.Add(new(copy, SubgroupId: null, item.Priority ?? Priority));
                NewestGroup.HasEnd |= item.EndsGroup;
            }

            bool hasAll = true;
            foreach (TrackSubscriber subscriber in _subscribers)
            {
                hasAll &= subscriber.TrySend(item);
            }

            return hasAll;
        }
    }

    /// <summary>
    /// Ends the track for every subscriber, after all that was written has reached the other side. Its application may not have read it yet.
    /// This doesn't wait for a subscriber that takes too little for <see cref="SubscriberTimeout"/>.
    /// </summary>
    public async ValueTask DisposeAsync() => await EndAsync(PublishDoneStatus.TrackEnded, "").ConfigureAwait(false);

    /// <summary>Does the same, and says why. Subgroups that aren't complete have to be ended before this.</summary>
    internal async Task EndAsync(PublishDoneStatus status, string reason)
    {
        List<(TrackSubscriber Subscriber, Task Arriving)> ending;
        lock (_lock)
        {
            _isOver = true;
            ending = _subscribers.ConvertAll(subscriber => (subscriber, subscriber.EndGroups()));
        }

        await Task.WhenAll(ending.Select(one => one.Subscriber.EndAsync(status == PublishDoneStatus.MalformedTrack ? Task.CompletedTask : one.Arriving, status, reason))).ConfigureAwait(false);
        lock (_lock)
        {
            NewestGroup.Clear(); // Not before, because someone can have asked for it just now.
        }
    }

    /// <summary>Adds a subscriber, which gets every object from here on.</summary>
    /// <param name="start">Asks the subscriber or answers it, given the largest object by now, the track's properties and when to give up.</param>
    /// <param name="cancellationToken">Gives up on asking.</param>
    internal async Task AddSubscriberAsync(Func<Location?, byte[], CancellationToken, Task<Publication>> start, CancellationToken cancellationToken = default)
    {
        using var asking = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var subscriber = new TrackSubscriber(this, asking);
        Location? largest;
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_isOver, this);
            largest = _largest;
            _subscribers.Add(subscriber);
            if (NewestGroup is { Objects.Count: > 0, Last: { HasEnded: true } last })
            {
                subscriber.End(last, tellsAnyway: true);
            }
        }

        Publication? publication = null;
        try
        {
            publication = await start(largest, _properties ?? _delivery.ToProperties(Priority), asking.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new RequestException(new(RequestError.Timeout, "There was no answer in time."));
        }
        finally
        {
            subscriber.Start(publication);
            if (publication is null)
            {
                Remove(subscriber);
            }
        }

        publication.Over.Register(() => Remove(subscriber));
    }

    internal async ValueTask WaitForRoomAsync(CancellationToken cancellationToken)
    {
        while (!IsLive && FindFull() is { } room)
        {
            await room.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Waits until there is room for the next object of someone else's subgroup. One that has nothing waiting can always go on: a subscriber may want it before
    /// the others that fill the room now, and would never take those then.
    /// </summary>
    internal async ValueTask WaitForRoomAsync(SubgroupWriter subgroup, CancellationToken cancellationToken)
    {
        while (!IsLive && FindRoom(subgroup) is { } room)
        {
            await room.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    internal SubgroupWriter StartSubgroup(GroupWriter group, byte? priority)
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_isOver, this);
            ObjectDisposedException.ThrowIf(group.HasEnded, group);
            if (group.NextId > 0)
            {
                // Its stream's header has said that the last object of the group is there.
                throw new InvalidOperationException("Subgroups have to be started before the group's first object is written.");
            }

            var subgroup = new SubgroupWriter(this, group, (ulong)group.Others.Count + 1, priority ?? Priority);
            group.Others.Add(subgroup);
            return subgroup;
        }
    }

    /// <summary>Starts a stream of someone else's objects.</summary>
    /// <param name="original">What the publisher's stream said. Only the alias of its track changes.</param>
    internal SubgroupWriter StartSubgroup(SubgroupHeader original)
    {
        lock (_lock)
        {
            SubgroupWriter subgroup = new GroupWriter(this, original).Main;
            subgroup.Arrival = ++_arrivals;
            _forwarded.Add(subgroup);
            return subgroup;
        }
    }

    /// <summary>Ends the subgroups of someone else's track that are still open. They aren't complete.</summary>
    internal void CutOff()
    {
        lock (_lock)
        {
            _forwarded.ToList().ForEach(subgroup => End(subgroup, isComplete: false));
        }
    }

    /// <summary>Returns the subgroups of someone else's track that came before this one, haven't ended and have its number. The lock protects this.</summary>
    internal IEnumerable<SubgroupWriter> FindEarlier(SubgroupWriter subgroup) =>
        _forwarded.Where(other => other.Arrival < subgroup.Arrival && other.Id == subgroup.Id);

    /// <summary>Sends someone else's object, in a subgroup that <see cref="StartSubgroup(SubgroupHeader)"/> has started. Call <see cref="WaitForRoomAsync(SubgroupWriter, CancellationToken)"/> first.</summary>
    internal void Send(SubgroupWriter subgroup, ulong objectId, ReadOnlySpan<byte> payload, ReadOnlySpan<byte> properties, ObjectStatus status = ObjectStatus.Normal)
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_isOver, this);
            ObjectDisposedException.ThrowIf(subgroup.HasEnded, subgroup);
            CutOffThoseBehind();
            Add(subgroup, objectId, payload, properties, status);
        }
    }

    internal void Send(SubgroupWriter subgroup, ReadOnlySpan<byte> payload, ObjectStatus status = ObjectStatus.Normal)
    {
        lock (_lock)
        {
            GroupWriter group = subgroup.Group;
            ObjectDisposedException.ThrowIf(_isOver, this);
            ObjectDisposedException.ThrowIf(group.HasEnded, group);
            ObjectDisposedException.ThrowIf(subgroup.HasEnded, subgroup);
            group.Order ??= _nextOrder++;
            Add(subgroup, group.NextId++, payload, properties: default, status);
        }
    }

    internal void End(GroupWriter group)
    {
        lock (_lock)
        {
            if (group.HasEnded)
            {
                return;
            }

            if (group is { Others.Count: > 0, NextId: > 0 } && !_isOver)
            {
                // Section "Object Status": without subgroups, the only stream says in its header that it has the last object. Here, any of them can have it.
                Send(group.Main, payload: default, ObjectStatus.EndOfGroup);
            }

            End(group.Main);
            group.Others.ForEach(subgroup => End(subgroup));
            group.HasEnded = true;
        }
    }

    /// <param name="subgroup">What has ended.</param>
    /// <param name="isComplete">Whether it has all of its objects. Otherwise, the subscribers hear that some are missing.</param>
    internal void End(SubgroupWriter subgroup, bool isComplete = true)
    {
        lock (_lock)
        {
            if (!subgroup.HasEnded)
            {
                subgroup.HasEnded = true;
                _forwarded.Remove(subgroup);
                if (isComplete && subgroup.EndsGroup && subgroup.Group.Id == NewestGroup.Id)
                {
                    (NewestGroup.HasEnd, NewestGroup.Last) = (true, subgroup);
                }

                bool tellsAnyway = isComplete && NewestGroup.Objects.Count > 0 && NewestGroup.Last == subgroup;
                _subscribers.ForEach(subscriber => subscriber.End(subgroup, isComplete, tellsAnyway));
            }
        }
    }

    internal void Release(TrackSubscriber subscriber, SubgroupWriter subgroup, GroupQueue queue)
    {
        lock (_lock)
        {
            subscriber.Release(subgroup, queue);
        }
    }

    internal void OnPartSent(TrackSubscriber subscriber, int length)
    {
        lock (_lock)
        {
            subscriber.OnTaken(length);
        }
    }

    internal Task? WaitForTurn(TrackSubscriber subscriber, GroupQueue queue)
    {
        lock (_lock)
        {
            return subscriber.WaitForTurn(queue);
        }
    }

    internal void OnWriting(TrackSubscriber subscriber, GroupQueue queue)
    {
        lock (_lock)
        {
            subscriber.OnWriting(queue);
        }
    }

    internal void OnSent(TrackSubscriber subscriber, GroupQueue queue, QueuedObject item)
    {
        lock (_lock)
        {
            subscriber.OnSent(queue, item);
            Release(item);
        }
    }

    internal void OnSent(TrackSubscriber subscriber, SubgroupWriter subgroup)
    {
        lock (_lock)
        {
            subscriber.OnSent(subgroup);
        }
    }

    internal async Task CutOffIfStuckAsync(TrackSubscriber subscriber)
    {
        lock (_lock)
        {
            if (!subscriber.IsStuck())
            {
                return;
            }
        }

        await subscriber.CutOffAsync().ConfigureAwait(false);
    }

    /// <summary>Says that the older objects of the newest group will come from its publisher, until <see cref="EndMissed"/>. Call this before anyone can subscribe.</summary>
    internal void ExpectMissed()
    {
        _missed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        NewestGroup.Id = _missedGroup = _largest!.Value.Group; // So that its end counts too, which can come before these.
    }

    /// <summary>Keeps one of these objects for those who ask for it. The other subscribers don't get it.</summary>
    internal void Keep(SubgroupHeader header, ulong objectId, ReadOnlySpan<byte> payload, ReadOnlySpan<byte> properties)
    {
        lock (_lock)
        {
            if (NewestGroup.TryReserve(new(header.GroupId, objectId), payload.Length + properties.Length + TrackSubscriber.ObjectCost))
            {
                NewestGroup.Add(new(Copy(objectId, payload, properties, ObjectStatus.Normal, uses: 1), header.SubgroupId, header.Priority!.Value)); // Each older object says its own.
            }
        }
    }

    internal void EndMissed() => _missed?.TrySetResult();

    /// <summary>Completes when nothing older will come of a group.</summary>
    internal Task WaitForMissedAsync(ulong group) => _missed is not null && group == _missedGroup ? _missed.Task : Task.CompletedTask;

    /// <summary>Returns what the track still has of a group, from its first object that counts up to a place, and whether the group ends there. Their memory isn't used again before <see cref="Return"/>.</summary>
    internal (IReadOnlyList<KeptObject> Objects, bool HasEnd) Take(Location end, ulong first)
    {
        lock (_lock)
        {
            List<KeptObject> taken = NewestGroup.Id == end.Group ? [.. NewestGroup.Objects.Where(kept => kept.Item.Id >= first && kept.Item.Id <= end.Object)] : [];
            taken.ForEach(kept => kept.Item.Hold());
            return (taken, NewestGroup.HasEnd && taken.Count > 0 && taken[^1] == NewestGroup.Objects[^1]);
        }
    }

    internal void Return(IReadOnlyList<KeptObject> taken)
    {
        lock (_lock)
        {
            foreach (KeptObject kept in taken)
            {
                Release(kept.Item);
            }
        }
    }

    private void Release(QueuedObject item)
    {
        if (item.Release() && _idle.Count < MaxRetainedBuffers && item.Size <= MaxRetainedBufferSize)
        {
            _idle.Push(item);
        }
    }

    /// <summary>Queues an object for everyone who has subscribed by now. The lock protects this.</summary>
    private void Add(SubgroupWriter subgroup, ulong objectId, ReadOnlySpan<byte> payload, ReadOnlySpan<byte> properties, ObjectStatus status)
    {
        bool startsSubgroup = !subgroup.HasObjects && subgroup.Original?.StartsSubgroup != false;
        subgroup.HasObjects = true;
        var location = new Location(subgroup.Group.Id, objectId);
        Count(location);
        bool isKept = NewestGroup.TryReserve(location, payload.Length + properties.Length + TrackSubscriber.ObjectCost);
        int uses = _subscribers.Count + (isKept ? 1 : 0);
        if (uses == 0)
        {
            return;
        }

        QueuedObject item = Copy(objectId, payload, properties, status, uses, startsSubgroup);
        if (isKept)
        {
            NewestGroup.Add(new(item, subgroup.Id, subgroup.Priority));
            NewestGroup.Last = status == ObjectStatus.Normal ? NewestGroup.Last : subgroup;
        }

        foreach (TrackSubscriber subscriber in _subscribers)
        {
            subscriber.Add(subgroup, item);
        }
    }

    private QueuedObject Copy(
        ulong objectId, ReadOnlySpan<byte> payload, ReadOnlySpan<byte> properties, ObjectStatus status, int uses, bool startsSubgroup = false)
    {
        QueuedObject item = _idle.TryPop(out QueuedObject? idle) ? idle : new();
        item.Fill(objectId, payload, Time.GetTimestamp(), uses, startsSubgroup, status, properties);
        return item;
    }

    private void Count(Location location) => _largest = _largest is { } last && last.IsAtLeast(location) ? last : location;

    /// <summary>
    /// Ends the subscriptions that have too much waiting while another one is far ahead. If none is, it's the publisher that is too fast.
    /// A live track skips something instead. The lock protects this.
    /// </summary>
    private void CutOffThoseBehind()
    {
        if (IsLive || !_subscribers.Exists(subscriber => subscriber.IsAhead))
        {
            return;
        }

        for (int i = _subscribers.Count - 1; i >= 0; i--)
        {
            TrackSubscriber subscriber = _subscribers[i];
            if (subscriber.IsFull)
            {
                _subscribers.RemoveAt(i); // What it still has is dropped once its subscription has ended.
                _ = Task.Run(subscriber.CutOffAsync); // Outside of the lock.
            }
        }
    }

    private Task<Task>? FindRoom(SubgroupWriter subgroup)
    {
        lock (_lock)
        {
            return _subscribers.TrueForAll(subscriber => subscriber.HasRoom) || _subscribers.Exists(subscriber => subscriber.IsAhead)
                || !_subscribers.Exists(subscriber => subscriber.HasWaiting(subgroup))
                ? null
                : Task.WhenAny(_subscribers.Select(subscriber => subscriber.WaitForChange()));
        }
    }

    private Task? FindFull()
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_isOver, this); // Which ends the waiting too.
            Task? full = null;
            foreach (TrackSubscriber subscriber in _subscribers)
            {
                full = subscriber.WaitForRoom() ?? full; // Asks all of them, so that the time of each one starts now.
            }

            return full;
        }
    }

    private void Remove(TrackSubscriber subscriber)
    {
        lock (_lock)
        {
            _subscribers.Remove(subscriber);
            _ = subscriber.EndGroups(); // Which only drops what still waits.
        }
    }
}
