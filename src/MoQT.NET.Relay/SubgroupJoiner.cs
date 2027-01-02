namespace MoQT.NET.Relay;

/// <summary>Makes one stream of those that several publishers send of the same subgroup. Several threads can use it at once.</summary>
/// <param name="track">What the relay passes on.</param>
/// <param name="maxRemembered">How many ranges of objects it remembers, and how many subgroups that are complete.</param>
/// <param name="first">What comes from the track's first publisher.</param>
internal sealed class SubgroupJoiner(PublishedTrack track, int maxRemembered, Subscription? first = null)
{
    private readonly Dictionary<SubgroupHeader, Shared> _subgroups = []; // By the fields of their streams.
    private readonly Queue<SubgroupHeader> _complete = [];

    public PublishedTrack Track => track;

    public Subscription? First => first;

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
    public JoinedStream Join(SubgroupHeader header)
    {
        lock (Lock)
        {
            SubgroupHeader key = header with { TrackAlias = 0, StartsSubgroup = true }; // Each publisher has its own alias, and can start in the middle.
            if (!_subgroups.TryGetValue(key, out Shared? subgroup))
            {
                _subgroups[key] = subgroup = new() { Writer = track.StartSubgroup(key) };
            }

            var stream = new JoinedStream(this, subgroup, key, header.StartsSubgroup);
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
