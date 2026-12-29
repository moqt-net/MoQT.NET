namespace MoQT.NET;

/// <summary>How to connect to a server, or how to accept clients.</summary>
public sealed class MoqtOptions
{
    /// <summary>The drafts that this side knows. Both sides use the newest one that they share.</summary>
    public IReadOnlyList<MoqtDraft> Drafts
    {
        get;
        init => field = [.. value]; // A copy, because the application can change its own list at any time.
    } = [MoqtDraft.Draft22, MoqtDraft.Draft18];

    /// <summary>
    /// Whether the other side can offer tracks, which <see cref="MoqtSession.ReadOffersAsync"/> returns then. Without this, they're all rejected,
    /// so that nobody waits for an answer from an application that doesn't read them.
    /// </summary>
    public bool AcceptsOffers { get; init; }

    /// <summary>A PEM file with a certificate to trust in place of the system's, as for a server of your own while testing. Only for connecting.</summary>
    public string? TrustedCertificateFile { get; init; }

    /// <summary>How many clients can be starting, or wait for the application to take them. Any others are refused. The default is 1000. Only for listening.</summary>
    public int ListenBacklog
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            field = value;
        }
    } = 1000;

    /// <summary>
    /// How long both sides have to start a session, from the first packet on. The default is 10 seconds.
    /// It can be a millisecond to about 24 days, or <see cref="Timeout.InfiniteTimeSpan"/>, with which a client that says nothing keeps its place.
    /// </summary>
    public TimeSpan HandshakeTimeout
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeInfinite: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long a connection stays open without a packet from the other side. The shorter time of both sides counts. The default is 30 seconds.
    /// It can be a millisecond to about 24 days, or <see cref="Timeout.InfiniteTimeSpan"/> to leave it to the other side.
    /// </summary>
    public TimeSpan IdleTimeout
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeInfinite: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How often a quiet connection sends something, so that it stays open. The default is 10 seconds, so that two packets can get lost.
    /// It has to be shorter than <see cref="IdleTimeout"/>, or <see cref="Timeout.InfiniteTimeSpan"/> to send nothing.
    /// </summary>
    public TimeSpan KeepAliveInterval
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeInfinite: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How many requests the other side can have open at once, from 1 to 65,535. Each track that it subscribes to or offers is one. The default is 256.
    /// It counts for the memory that <see cref="MaxUnreadBytes"/> is about.
    /// </summary>
    public int MaxInboundBidirectionalStreams
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, ushort.MaxValue);
            field = value;
        }
    } = 256;

    /// <summary>
    /// How many groups the other side can have under way at once, over all its tracks. One less, in fact, because its control stream counts too.
    /// It can be 2 to 65,535, and the default is 256. It counts for the memory that <see cref="MaxUnreadBytes"/> is about.
    /// </summary>
    public int MaxInboundUnidirectionalStreams
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 2);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, ushort.MaxValue);
            field = value;
        }
    } = 256;

    /// <summary>How much of a stream is taken before the application reads it, from 4 KiB. After that, the other side has to wait. The default is 64 KiB.</summary>
    public int MaxUnreadBytesPerStream
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 4 << 10);
            field = value;
        }
    } = 64 << 10;

    /// <summary>
    /// How much more can arrive on a whole connection before the application reads it, from 64 KiB. The default is 16 MiB.
    /// The other side can make this one hold as much as that and <see cref="MaxUnreadBytesPerStream"/> for each stream that it can have open.
    /// With the defaults, that's 48 MiB for each session. A connection with a long delay needs more to be fast.
    /// </summary>
    public int MaxUnreadBytes
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 64 << 10);
            field = value;
        }
    } = 16 << 20;

    /// <summary>Checks what depends on more than one of them.</summary>
    internal void ThrowIfUnusable()
    {
        if (Drafts.Count == 0)
        {
            throw new ArgumentException($"{nameof(Drafts)} is empty.");
        }

        if (IdleTimeout != Timeout.InfiniteTimeSpan && KeepAliveInterval >= IdleTimeout)
        {
            throw new ArgumentException($"{nameof(KeepAliveInterval)} is {KeepAliveInterval}, but it has to be shorter than {nameof(IdleTimeout)}, which is {IdleTimeout}.");
        }
    }
}
