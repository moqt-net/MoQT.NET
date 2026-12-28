namespace MoQT.NET.Quic;

/// <summary>Keeps track of the datagrams that MsQuic hasn't sent yet, because it lets any number of them wait for any time.</summary>
internal sealed class DatagramBacklog
{
    private const uint MaxCount = 256;

    private readonly long[] _times = new long[MaxCount];
    private uint _added;
    private uint _removed;

    /// <summary>Makes room for a datagram. Returns false if it should be dropped.</summary>
    /// <param name="now">The time in milliseconds.</param>
    /// <param name="maxWait">How long the first one in line can have waited, because this one would wait about as long.</param>
    public bool TryAdd(long now, TimeSpan maxWait)
    {
        uint removed = Volatile.Read(ref _removed);
        uint count = _added - removed;
        if (count == MaxCount
            || (count > 0 && maxWait != Timeout.InfiniteTimeSpan && now - _times[removed % MaxCount] > maxWait.TotalMilliseconds))
        {
            return false;
        }

        _times[_added++ % MaxCount] = now;
        return true;
    }

    /// <summary>
    /// Takes the first one off. This can happen while another thread adds one. If it's the last one that couldn't be sent, the others' times
    /// are off by one place, which does no harm.
    /// </summary>
    public void Remove() => Interlocked.Increment(ref _removed);
}
