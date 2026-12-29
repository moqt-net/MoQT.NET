namespace MoQT.NET.Quic;

/// <summary>Keeps track of the datagrams that MsQuic hasn't sent yet, because it lets any number of them wait for any time.</summary>
/// <param name="maxCount">How many can wait.</param>
internal sealed class DatagramBacklog(int maxCount)
{
    private readonly long[] _times = new long[maxCount];
    private ulong _added;
    private ulong _removed;

    /// <summary>Makes room for a datagram. Returns false if it should be dropped.</summary>
    /// <param name="now">The time in milliseconds.</param>
    /// <param name="maxWait">How long the first one in line can have waited, because this one would wait about as long.</param>
    public bool TryAdd(long now, TimeSpan maxWait)
    {
        ulong removed = Volatile.Read(ref _removed);
        ulong count = _added - removed;
        if (count == (ulong)maxCount
            || (count > 0 && maxWait != Timeout.InfiniteTimeSpan && now - _times[removed % (ulong)maxCount] > maxWait.TotalMilliseconds))
        {
            return false;
        }

        _times[_added++ % (ulong)maxCount] = now;
        return true;
    }

    /// <summary>
    /// Takes the first one off. This can happen while another thread adds one. If it's the last one that couldn't be sent, the others' times
    /// are off by one place, which does no harm.
    /// </summary>
    public void Remove() => Interlocked.Increment(ref _removed);
}
