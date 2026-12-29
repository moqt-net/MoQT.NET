using System.Diagnostics;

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
    private const int MaxIdle = 16;
    private const int MaxIdleSize = 1 << 20; // Larger objects are rare, and their memory isn't kept.

    private readonly Lock _lock = new();
    private readonly Delivery _delivery;
    private readonly List<TrackSubscriber> _subscribers = [];
    private readonly Stack<QueuedObject> _idle = new(MaxIdle);
    private ulong _nextGroup = (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(); // Section "Group IDs": they go up, also after a restart.
    private Location? _largest;
    private bool _isOver;

    /// <param name="name">The track's name. Its namespace can't start with ".session", which the drafts keep for themselves.</param>
    /// <param name="delivery">What happens to the track's data when a subscriber is slow. Without this, everything arrives.</param>
    public PublishedTrack(TrackName name, Delivery? delivery = null)
    {
        ArgumentNullException.ThrowIfNull(name);
        if (name.Namespace is [".session", ..])
        {
            throw new ArgumentException("Applications can't publish under the namespace .session.", nameof(name)); // Section "Session-Level Tracks and Namespaces"
        }

        Name = name;
        _delivery = delivery ?? Delivery.Complete;
    }

    /// <summary>The track's name.</summary>
    public TrackName Name { get; }

    /// <summary>
    /// 0 is sent first and 255 last, compared with the other tracks of a session. Without a choice, it's 128.
    /// If the others leave nothing for a complete track for 10 seconds, it can lose its subscribers, because they seem to take too little.
    /// </summary>
    public byte Priority { get; init; } = Publication.DefaultPriority;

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

    /// <summary>How long a subscriber can take too little while someone waits for it.</summary>
    internal TimeSpan TakingLimit { get; init; } = TimeSpan.FromSeconds(10);

    internal bool IsLive => _delivery.IsLive;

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
            var item = new ObjectDatagram(TrackAlias: 0, _nextGroup++, ObjectId: 0, Priority: null, payload, EndsGroup: true);
            _largest = new(item.GroupId, item.ObjectId);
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
    /// This doesn't wait for a subscriber that takes nothing for 10 seconds.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        List<(TrackSubscriber Subscriber, Task Arriving)> ending;
        lock (_lock)
        {
            _isOver = true;
            ending = _subscribers.ConvertAll(subscriber => (subscriber, subscriber.EndGroups()));
        }

        await Task.WhenAll(ending.Select(one => one.Subscriber.EndAsync(one.Arriving))).ConfigureAwait(false);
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
        }

        Publication? publication = null;
        try
        {
            publication = await start(largest, _delivery.ToProperties(Priority), asking.Token).ConfigureAwait(false);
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

    internal void Send(GroupWriter group, ReadOnlySpan<byte> payload)
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_isOver, this);
            ObjectDisposedException.ThrowIf(group.HasEnded, group);
            var location = new Location(group.Id, group.NextId++);
            _largest = _largest is { } last && last.IsAtLeast(location) ? last : location;
            if (_subscribers.Count == 0)
            {
                return;
            }

            QueuedObject item = _idle.TryPop(out QueuedObject? idle) ? idle : new();
            item.Fill(location.Object, payload, Stopwatch.GetTimestamp(), uses: _subscribers.Count);
            foreach (TrackSubscriber subscriber in _subscribers)
            {
                subscriber.Add(group, item);
            }
        }
    }

    internal void End(GroupWriter group)
    {
        lock (_lock)
        {
            if (!group.HasEnded)
            {
                group.HasEnded = true;
                _subscribers.ForEach(subscriber => subscriber.End(group));
            }
        }
    }

    internal void OnPartSent(TrackSubscriber subscriber, int length)
    {
        lock (_lock)
        {
            subscriber.OnTaken(length);
        }
    }

    internal void OnSent(TrackSubscriber subscriber, GroupQueue queue, QueuedObject item)
    {
        lock (_lock)
        {
            subscriber.OnSent(queue, item);
            if (item.Release() && _idle.Count < MaxIdle && item.Size <= MaxIdleSize)
            {
                _idle.Push(item);
            }
        }
    }

    internal void OnSent(TrackSubscriber subscriber, GroupWriter group)
    {
        lock (_lock)
        {
            subscriber.OnSent(group);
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
