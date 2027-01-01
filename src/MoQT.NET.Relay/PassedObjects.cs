namespace MoQT.NET.Relay;

/// <summary>Remembers which objects of a track were passed on, so that each goes out once. Several threads can use it at once.</summary>
/// <param name="maxRanges">How many ranges of objects it remembers.</param>
internal sealed class PassedObjects(int maxRanges)
{
    private readonly Lock _lock = new();
    private readonly List<Range> _ranges = []; // In the order of the track. Two that touch become one.
    private long _count;

    /// <summary>Notes an object. Returns false if it was noted before. If that's forgotten, it's new again.</summary>
    public bool TryAdd(Location location)
    {
        lock (_lock)
        {
            int next = _ranges.Count;
            while (next > 0 && !location.IsAtLeast(_ranges[next - 1].Start)) // From the end, because most objects belong there.
            {
                next--;
            }

            Range? before = next > 0 && _ranges[next - 1].Start.Group == location.Group ? _ranges[next - 1] : null;
            if (location.Object <= before?.Last)
            {
                return false;
            }

            (Location start, ulong last) = (location, location.Object);
            if (next < _ranges.Count && _ranges[next].Start == location with { Object = last + 1 })
            {
                last = _ranges[next].Last;
                _ranges.RemoveAt(next);
            }

            if (before?.Last + 1 == location.Object)
            {
                start = before!.Value.Start;
                _ranges.RemoveAt(--next);
            }

            _ranges.Insert(next, new(start, last, _count++));
            if (_ranges.Count > maxRanges)
            {
                _ranges.Remove(_ranges.MinBy(range => range.Changed));
            }

            return true;
        }
    }

    /// <param name="Start">Its first object.</param>
    /// <param name="Last">The number of its last object, in the same group.</param>
    /// <param name="Changed">One that has grown later has a higher one.</param>
    private readonly record struct Range(Location Start, ulong Last, long Changed);
}
