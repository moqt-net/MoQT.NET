namespace MoQT.NET;

/// <summary>What happens to a track's data when the network or the other side is slow.</summary>
/// <remarks>
/// The publisher and each subscriber choose for themselves. Data is skipped if either of them chose <see cref="Live"/>, after the shorter of their two ages.
/// Drafts 18 and 22, section "Delivery Timeouts and Data Reliability".
/// </remarks>
public sealed class Delivery
{
    private readonly ulong _maxAge; // In milliseconds, or 0 for any.

    private Delivery(ulong maxAge) => _maxAge = maxAge;

    /// <summary>
    /// This side doesn't skip anything. This suits chat and files.
    /// If a slow subscriber makes the publisher wait, it has to take 64 KiB every 10 seconds. Otherwise, its subscription is ended.
    /// </summary>
    public static Delivery Complete { get; } = new(0);

    /// <summary>
    /// Data that waits for too long is skipped, so what arrives is new. This suits sound and video.
    /// A publisher also skips a subscriber's oldest group, or the rest of it, when more than 8 MiB waits for that subscriber.
    /// </summary>
    /// <param name="maxAge">How long data can wait, from a millisecond to about 24 days.</param>
    public static Delivery Live(TimeSpan maxAge)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxAge.TotalMilliseconds, 1, nameof(maxAge));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxAge.TotalMilliseconds, int.MaxValue, nameof(maxAge));
        return new((ulong)maxAge.TotalMilliseconds);
    }

    internal bool IsLive => _maxAge > 0;

    /// <summary>What a publisher says about its track.</summary>
    internal byte[] ToProperties(byte priority)
    {
        var writer = new MessageWriter();
        if (IsLive)
        {
            writer.WriteKey((ulong)PropertyType.ObjectDeliveryTimeout);
            writer.WriteNumber(_maxAge);
            writer.WriteKey((ulong)PropertyType.SubgroupDeliveryTimeout);
            writer.WriteNumber(_maxAge);
        }

        if (priority != Publication.DefaultPriority)
        {
            writer.WriteKey((ulong)PropertyType.DefaultPublisherPriority);
            writer.WriteNumber(priority);
        }

        return writer.Written.ToArray();
    }

    /// <summary>What a subscriber asks for.</summary>
    internal MessageParameters ToParameters() =>
        IsLive ? new() { ObjectDeliveryTimeout = _maxAge, SubgroupDeliveryTimeout = _maxAge } : new();
}
