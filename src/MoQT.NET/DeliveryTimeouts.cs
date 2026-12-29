namespace MoQT.NET;

/// <summary>
/// Drafts 18 and 22, section "Delivery Timeouts and Data Reliability": how long a live track's data can wait to be sent, in milliseconds.
/// The publisher sets it as a property and the subscriber as a parameter. The smaller one counts, and 0 is none.
/// </summary>
internal sealed class DeliveryTimeouts(byte[] trackProperties, MessageParameters wishes)
{
    private readonly ulong _object = FindForObject(trackProperties) ?? 0;
    private readonly ulong _subgroup = FindForSubgroup(trackProperties) ?? 0;
    private ulong _wishedObject = wishes.ObjectDeliveryTimeout ?? 0;
    private ulong _wishedSubgroup = wishes.SubgroupDeliveryTimeout ?? 0;

    /// <summary>Finds OBJECT_DELIVERY_TIMEOUT in the properties of a track or an object.</summary>
    public static ulong? FindForObject(ReadOnlySpan<byte> properties) => new MessageReader(properties).FindNumber(PropertyType.ObjectDeliveryTimeout);

    /// <summary>Finds SUBGROUP_DELIVERY_TIMEOUT in them.</summary>
    public static ulong? FindForSubgroup(ReadOnlySpan<byte> properties) => new MessageReader(properties).FindNumber(PropertyType.SubgroupDeliveryTimeout);

    /// <summary>Whether data can be given up at all.</summary>
    public bool IsLive => ForDatagram() != Timeout.InfiniteTimeSpan;

    /// <summary>For an object, until it goes to the transport.</summary>
    /// <param name="own">What the first object of the subgroup says, which replaces the track's property, even if it's 0.</param>
    public TimeSpan ForObject(ulong? own = null) => Combine(own ?? _object, _wishedObject);

    /// <summary>For a subgroup, from its end until all of it has arrived.</summary>
    /// <param name="own">The same.</param>
    public TimeSpan ForSubgroup(ulong? own = null) => Combine(own ?? _subgroup, _wishedSubgroup);

    /// <summary>For an object in a datagram, until that is sent: the smaller of the two.</summary>
    public TimeSpan ForDatagram()
    {
        (TimeSpan first, TimeSpan second) = (ForObject(), ForSubgroup());
        return first == Timeout.InfiniteTimeSpan || (second != Timeout.InfiniteTimeSpan && second < first) ? second : first;
    }

    public void Change(MessageParameters changes)
    {
        _wishedObject = changes.ObjectDeliveryTimeout ?? _wishedObject;
        _wishedSubgroup = changes.SubgroupDeliveryTimeout ?? _wishedSubgroup;
    }

    private static TimeSpan Combine(ulong own, ulong wished)
    {
        ulong milliseconds = own == 0 || wished == 0 ? Math.Max(own, wished) : Math.Min(own, wished);
        return milliseconds is > 0 and <= int.MaxValue
            ? TimeSpan.FromMilliseconds(milliseconds)
            : Timeout.InfiniteTimeSpan; // More than 24 days is none as well. That's a choice of this library, because timers don't go much further.
    }
}
