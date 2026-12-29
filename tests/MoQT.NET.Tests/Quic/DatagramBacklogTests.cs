using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

// Drafts 18 and 22, section "Delivery Timeouts and Data Reliability": "implementations SHOULD either minimize datagram queueing, or use
// datagram queueing mechanisms that support time bounds".
public class DatagramBacklogTests
{
    private readonly DatagramBacklog _backlog = new(maxCount: 5);

    [Fact]
    public void Only_so_many_can_wait()
    {
        for (int i = 0; i < 5; i++)
        {
            Assert.True(_backlog.TryAdd(now: 0, Timeout.InfiniteTimeSpan));
        }

        Assert.False(_backlog.TryAdd(now: 0, Timeout.InfiniteTimeSpan));
        _backlog.Remove();
        Assert.True(_backlog.TryAdd(now: 0, Timeout.InfiniteTimeSpan));
        Assert.False(_backlog.TryAdd(now: 0, Timeout.InfiniteTimeSpan));
    }

    [Fact]
    public void One_that_would_wait_too_long_is_dropped()
    {
        var maxWait = TimeSpan.FromMilliseconds(100);
        Assert.True(_backlog.TryAdd(now: 1000, maxWait));
        Assert.True(_backlog.TryAdd(now: 1050, maxWait));
        Assert.True(_backlog.TryAdd(now: 1100, maxWait));

        Assert.False(_backlog.TryAdd(now: 1101, maxWait));
        Assert.True(_backlog.TryAdd(now: 1101, Timeout.InfiniteTimeSpan));

        _backlog.Remove(); // Now the one from 1050 is the first in line.
        Assert.True(_backlog.TryAdd(now: 1150, maxWait));
        Assert.False(_backlog.TryAdd(now: 1151, maxWait));
        for (int i = 0; i < 4; i++)
        {
            _backlog.Remove();
        }

        Assert.True(_backlog.TryAdd(now: 9000, maxWait));
    }
}
