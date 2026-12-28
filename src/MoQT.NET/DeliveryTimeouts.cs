namespace MoQT.NET;

/// <summary>
/// Drafts 18 and 22, section "Delivery Timeouts and Data Reliability": how long a live track's data can wait to be sent, in milliseconds.
/// The publisher sets it as a property and the subscriber as a parameter. The smaller one counts, and 0 is none.
/// </summary>
internal sealed class DeliveryTimeouts(byte[] trackProperties, MessageParameters wishes)
{
    private const ulong ObjectProperty = 0x2;

    private readonly ulong _object = new MessageReader(trackProperties).FindNumber(ObjectProperty);
    private ulong _wishedObject = wishes.ObjectDeliveryTimeout ?? 0;

    /// <summary>For an object, until it goes to the transport.</summary>
    public TimeSpan Object => Combine(_object, _wishedObject);

    public void Change(MessageParameters changes) => _wishedObject = changes.ObjectDeliveryTimeout ?? _wishedObject;

    private static TimeSpan Combine(ulong own, ulong wished)
    {
        ulong milliseconds = own == 0 || wished == 0 ? Math.Max(own, wished) : Math.Min(own, wished);
        return milliseconds is > 0 and <= int.MaxValue
            ? TimeSpan.FromMilliseconds(milliseconds)
            : Timeout.InfiniteTimeSpan; // More than 24 days is none as well. That's a choice of this library, because timers don't go much further.
    }
}
