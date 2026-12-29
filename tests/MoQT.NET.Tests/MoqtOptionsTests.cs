namespace MoQT.NET.Tests;

public class MoqtOptionsTests
{
    [Fact]
    public void Times_and_limits_are_checked()
    {
        var tooLong = TimeSpan.FromDays(25);
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { ListenBacklog = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { HandshakeTimeout = TimeSpan.Zero });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { HandshakeTimeout = tooLong });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { IdleTimeout = TimeSpan.Zero });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { IdleTimeout = tooLong });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { KeepAliveInterval = TimeSpan.Zero });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { KeepAliveInterval = tooLong });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxInboundBidirectionalStreams = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxInboundBidirectionalStreams = 65_536 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxInboundUnidirectionalStreams = 1 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxInboundUnidirectionalStreams = 65_536 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxUnreadBytesPerStream = 4095 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxUnreadBytes = 65_535 });
    }

    // RFC 9000, section 10.1.2, "Deferring Idle Timeout": what keeps a connection open has to come before the timeout.
    [Theory]
    [InlineData(10_000, 30_000, true)]
    [InlineData(10_000, 10_000, false)]
    [InlineData(10_000, 5_000, false)]
    [InlineData(10_000, Timeout.Infinite, true)]
    [InlineData(Timeout.Infinite, 5_000, true)]
    public void A_connection_has_to_be_kept_open_before_it_times_out(int keepAlive, int idle, bool fits)
    {
        var options = new MoqtOptions { KeepAliveInterval = TimeSpan.FromMilliseconds(keepAlive), IdleTimeout = TimeSpan.FromMilliseconds(idle) };

        string? error = Record.Exception(options.ThrowIfUnusable)?.Message;

        Assert.Equal(fits, error is null);
        Assert.True(fits || (error!.Contains("KeepAliveInterval", StringComparison.Ordinal) && error.Contains("IdleTimeout", StringComparison.Ordinal)));
    }
}
