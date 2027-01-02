namespace MoQT.NET.Relay;

/// <summary>Makes one stream of those that several publishers send of the same subgroup. Several threads can use it at once.</summary>
/// <param name="track">What the relay passes on.</param>
/// <param name="maxRemembered">How many ranges of objects it remembers, and how many subgroups that are complete.</param>
/// <param name="first">What comes from the track's first publisher.</param>
internal sealed class SubgroupJoiner(PublishedTrack track, int maxRemembered, Subscription? first = null)
{
    private readonly Dictionary<SubgroupHeader, Shared> _subgroups = []; // By the fields of their streams.
    private readonly Queue<SubgroupHeader> _complete = [];
    private readonly List<(Shared Subgroup, SubgroupHeader Key, TrackPublisher? Publisher)> _held = []; // Those without a publisher, until one comes back with them.

    public PublishedTrack Track => track;

    public Subscription? First => first;

    /// <summary>How long a publisher can send nothing before its groups end, if another one has a later group. With 0, they don't.</summary>
    public TimeSpan MaxSilence { get; init; }

    public PassedObjects Passed { get; } = new(maxRemembered);

    /// <summary>Protects this, and what follows of its subgroups.</summary>
    public Lock Lock { get; } = new();

    /// <summary>Whether the track has started over, with another one of these.</summary>
    public bool IsOver { get; private set; }

    /// <summary>Takes no more objects, and cuts off what is open. What is being passed on goes to the one that comes after this.</summary>
    public void Stop()
    {
        lock (Lock)
        {
            IsOver = true;
            track.CutOff();
        }
    }

    /// <summary>Starts to pass on a publisher's stream, even if its first object isn't here yet, so that later ones know that there is an earlier one.</summary>
    /// <param name="header">What its publisher said.</param>
    /// <param name="publisher">Who that is. Null if it doesn't matter.</param>
    /// <param name="isFilled">Whether that one has sent all that came before it already, so that nothing can be missing in between.</param>
    public JoinedStream Join(SubgroupHeader header, TrackPublisher? publisher, bool isFilled = false)
    {
        lock (Lock)
        {
            SubgroupHeader key = header with { TrackAlias = 0, StartsSubgroup = true }; // Each publisher has its own alias, and can start in the middle.
            if (!_subgroups.TryGetValue(key, out Shared? subgroup))
            {
                // What a publisher sends again doesn't say all that its first stream did.
                (subgroup, SubgroupHeader original, _) = _held.Find(one => one.Key.GroupId == key.GroupId && one.Key.SubgroupId == key.SubgroupId);
                key = subgroup is null ? key : original;
            }

            if (subgroup is null)
            {
                _subgroups[key] = subgroup = new() { Writer = track.StartSubgroup(key) };
                if (_held.Exists(one => one.Key.GroupId < header.GroupId))
                {
                    _ = CutOffHeldLaterAsync(header.GroupId); // Their streams can be slower than its own.
                }

                if (publisher is not null && MaxSilence > TimeSpan.Zero)
                {
                    _subgroups.Where(one => one.Key.GroupId < header.GroupId).ToList().ForEach(one => _ = CutOffSilentAsync(one.Value, one.Key, publisher));
                }
            }

            _held.RemoveAll(one => one.Subgroup == subgroup);
            var stream = new JoinedStream(this, subgroup, key, header.StartsSubgroup || isFilled, isFilled ? subgroup.Last : null) { Publisher = publisher };
            subgroup.Open.Add(stream);
            return stream;
        }
    }

    /// <summary>Ends the stream that the subscribers get. If it was complete, another publisher that is late doesn't start it again.</summary>
    public void End(Shared subgroup, SubgroupHeader key, bool isComplete)
    {
        track.End(subgroup.Writer!, isComplete);
        subgroup.Writer = null;
        if (!isComplete)
        {
            _subgroups.Remove(key);
            return;
        }

        _complete.Enqueue(key);
        if (_complete.Count > maxRemembered)
        {
            _subgroups.Remove(_complete.Dequeue());
        }
    }

    /// <summary>Keeps a subgroup open that nobody sends now.</summary>
    /// <param name="subgroup">The subgroup.</param>
    /// <param name="key">The fields of its stream.</param>
    /// <param name="publisher">Who has sent it last.</param>
    public void Hold(Shared subgroup, SubgroupHeader key, TrackPublisher? publisher) => _held.Add((subgroup, key, publisher));

    /// <summary>Ends those that are kept open. The subscribers hear that something is missing, and can go on with the next group.</summary>
    /// <param name="before">Only those of the groups before this one.</param>
    /// <param name="publisher">Only those that this one has sent last. Null for all.</param>
    public void CutOffHeld(ulong before = ulong.MaxValue, TrackPublisher? publisher = null)
    {
        lock (Lock)
        {
            foreach ((Shared Subgroup, SubgroupHeader Key, TrackPublisher? Publisher) one in _held.FindAll(one => one.Key.GroupId < before && (publisher is null || one.Publisher == publisher)))
            {
                _held.Remove(one);
                End(one.Subgroup, one.Key, isComplete: false);
            }
        }
    }

    /// <summary>Does that after <see cref="RelayOptions.ReorderingTimeout"/>, unless they go on by then.</summary>
    public async Task CutOffHeldLaterAsync(ulong before = ulong.MaxValue, TrackPublisher? publisher = null)
    {
        await Task.Delay(track.ReorderingTimeout, track.Time).ConfigureAwait(false);
        CutOffHeld(before, publisher);
    }

    /// <summary>
    /// Ends a subgroup once its publishers have been silent for too long, because another one has a later group. They may have crashed, and it can take long
    /// until their connections time out. If one of them goes on after all, that goes to a new stream.
    /// </summary>
    private async Task CutOffSilentAsync(Shared subgroup, SubgroupHeader key, TrackPublisher other)
    {
        while (true)
        {
            TimeSpan left;
            lock (Lock)
            {
                if (subgroup.Writer is null || subgroup.Open is [] || subgroup.Open.Exists(stream => stream.Publisher == other))
                {
                    return;
                }

                left = MaxSilence - subgroup.Open.Min(stream => track.Time.GetElapsedTime(stream.Publisher!.LastHeard));
                if (left <= TimeSpan.Zero)
                {
                    End(subgroup, key, isComplete: false);
                    return;
                }
            }

            await Task.Delay(left, track.Time).ConfigureAwait(false);
        }
    }

    /// <summary>A subgroup that one or more publishers send.</summary>
    internal sealed class Shared
    {
        private TaskCompletionSource? _changed; // Null if nobody waits.

        /// <summary>The stream that the subscribers get. Null once it has ended.</summary>
        public SubgroupWriter? Writer { get; set; }

        /// <summary>The last object of that stream.</summary>
        public ulong? Last { get; set; }

        /// <summary>The publishers' streams of it that are open.</summary>
        public List<JoinedStream> Open { get; } = [];

        /// <summary>Completes with the next <see cref="Change"/>.</summary>
        public Task Changed => (_changed ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;

        /// <summary>Tells those that wait that there was an object, or that a stream waits or has ended.</summary>
        public void Change()
        {
            _changed?.SetResult();
            _changed = null;
        }
    }
}
