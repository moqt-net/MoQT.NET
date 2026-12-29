namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Delivery Timeouts and Data Reliability".
public class DeliveryTests
{
    // 0x02 is OBJECT_DELIVERY_TIMEOUT, 0x06 is SUBGROUP_DELIVERY_TIMEOUT, and 0x0e is DEFAULT PUBLISHER PRIORITY, which is 128 "if omitted".
    [Theory]
    [InlineData(null, 128, "")]
    [InlineData(null, 0, "0e00")]
    [InlineData(100, 128, "0264" + "0464")]
    [InlineData(100, 1, "0264" + "0464" + "0801")]
    public void A_publisher_says_how_a_track_is_delivered(int? maxAge, byte priority, string properties) =>
        Assert.Equal(properties, Convert.ToHexStringLower(Create(maxAge).ToProperties(priority)));

    // The subscriber's parameters are the same two timeouts, and "0 indicates no timeout", as does leaving them out.
    [Theory]
    [InlineData(null, null)]
    [InlineData(2000, 2000ul)]
    public void A_subscriber_asks_for_the_same(int? maxAge, ulong? timeout)
    {
        MessageParameters wishes = Create(maxAge).ToParameters();

        Assert.Equal((timeout, timeout), (wishes.ObjectDeliveryTimeout, wishes.SubgroupDeliveryTimeout));
    }

    // Which is what a timer can take, and a timeout of 0 would mean that there is none.
    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    [InlineData(int.MaxValue + 1L)]
    public void An_age_has_limits(long milliseconds) =>
        Assert.Throws<ArgumentOutOfRangeException>(() => Delivery.Live(TimeSpan.FromMilliseconds(milliseconds)));

    private static Delivery Create(int? maxAge) => maxAge is { } age ? Delivery.Live(TimeSpan.FromMilliseconds(age)) : Delivery.Complete;
}
