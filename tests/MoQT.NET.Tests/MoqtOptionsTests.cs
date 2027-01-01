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
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { StreamWindow = 2048 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { StreamWindow = 5000 }); // MsQuic only takes powers of two.
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { CongestionControl = (CongestionControl)2 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { ReorderingTimeout = TimeSpan.FromTicks(-1) });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { ReorderingTimeout = Timeout.InfiniteTimeSpan });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { DrainTimeout = Timeout.InfiniteTimeSpan });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { DrainTimeout = tooLong });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { CloseTimeout = Timeout.InfiniteTimeSpan });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { CloseTimeout = tooLong });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { RetryAfter = tooLong });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxPendingRequests = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxFoundNamespaces = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxObjectSize = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxObjectSize = int.MaxValue });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxObjectPropertiesSize = -1 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxWaitingDatagrams = -1 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxWaitingDatagrams = 65_537 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtOptions { MaxRequestHeadersSize = 1023 });
    }

    // RFC 6454, section 6.2, "ASCII Serialization of an Origin".
    [Theory]
    [InlineData("https://example.com", true)]
    [InlineData("http://localhost:5000", true)]
    [InlineData("https://[::1]:5000", true)]
    [InlineData("https://xn--mller-kva.example", true)]
    [InlineData("https://m\u00fcller.example", false)]
    [InlineData("https://example.com/", false)]
    [InlineData("https://example.com/a", false)]
    [InlineData("https://example.com:443", false)] // Browsers leave out the usual port.
    [InlineData("https://Example.com", false)]
    [InlineData("https://me@example.com", false)]
    [InlineData("https://*.example.com", false)]
    [InlineData("example.com", false)]
    [InlineData("*", false)]
    [InlineData("null", false)]
    [InlineData("", false)]
    [InlineData(null, false)]
    public void Only_what_a_browser_sends_can_be_allowed(string? origin, bool isValid) =>
        Assert.Equal(isValid, Record.Exception(() => new MoqtOptions { AllowedOrigins = [origin!] }) is null);

    [Fact]
    public void The_defaults_inside_a_session_are_as_documented()
    {
        var options = new MoqtOptions();
        Assert.Equal((TimeSpan.FromSeconds(5), TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(1)), (options.ReorderingTimeout, options.DrainTimeout, options.RetryAfter));
        Assert.Equal(TimeSpan.FromSeconds(5), options.CloseTimeout);
        Assert.Equal((1000, 256, 1000), (options.MaxPendingRequests, options.MaxWaitingDatagrams, options.MaxWaitingStreams));
        Assert.Equal((64 << 20, 64 << 10), (options.MaxObjectSize, options.MaxObjectPropertiesSize));
        Assert.Equal((1000, 64 << 10), (options.ListenBacklog, options.MaxUnreadBytesPerStream));
        Assert.Equal((4 << 20, 256 << 10), (options.MaxUnreadBytes, options.StreamWindow));
    }

    // RFC 9000, section 4.1: what a stream receives counts for the connection's limit too.
    [Theory]
    [InlineData(256 << 10, 256 << 10, true)]
    [InlineData(256 << 10, (256 << 10) - 1, false)]
    public void A_stream_cant_have_a_larger_window_than_its_connection(int stream, int connection, bool fits)
    {
        var options = new MoqtOptions { StreamWindow = stream, MaxUnreadBytes = connection };

        string? error = Record.Exception(options.ThrowIfUnusable)?.Message;

        Assert.Equal(fits, error is null);
        Assert.True(fits || (error!.Contains("StreamWindow", StringComparison.Ordinal) && error.Contains("MaxUnreadBytes", StringComparison.Ordinal)));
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
