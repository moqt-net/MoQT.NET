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

    /// <summary>0 is sent first and 255 last, compared with the other tracks of a session. Without a choice, it's 128.</summary>
    public byte Priority { get; init; } = Publication.DefaultPriority;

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
    /// Ends the track for every subscriber, after all that was written has reached the other side. Its application may not have read it yet.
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
    /// <param name="start">Asks the subscriber or answers it, given the largest object by now and the track's properties.</param>
    internal async Task AddSubscriberAsync(Func<Location?, byte[], Task<Publication>> start)
    {
        var subscriber = new TrackSubscriber(this);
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
            publication = await start(largest, _delivery.ToProperties(Priority)).ConfigureAwait(false);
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
        while (!_delivery.IsLive && FindFull() is { } room)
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

    internal void OnSent(TrackSubscriber subscriber, QueuedObject item)
    {
        lock (_lock)
        {
            subscriber.OnSent(item);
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

    private Task? FindFull()
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_isOver, this); // Which ends the waiting too.
            foreach (TrackSubscriber subscriber in _subscribers)
            {
                if (subscriber.Room is { } room)
                {
                    return room;
                }
            }

            return null;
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
