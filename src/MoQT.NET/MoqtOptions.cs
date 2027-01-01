using System.Numerics;
using System.Text;

namespace MoQT.NET;

/// <summary>How to connect to a server, or how to accept clients. Each choice is about one session, and counts for both unless it says otherwise.</summary>
public sealed class MoqtOptions
{
    /// <summary>The drafts that this side knows. Both sides use the newest one that they share.</summary>
    public IReadOnlyList<MoqtDraft> Drafts
    {
        get;
        init => field = [.. value]; // A copy, because the application can change its own list at any time.
    } = [MoqtDraft.Draft23, MoqtDraft.Draft22, MoqtDraft.Draft18];

    /// <summary>
    /// Whether the other side can offer tracks, which <see cref="MoqtSession.ReadOffersAsync"/> returns then. Without this, they're all rejected,
    /// so that nobody waits for an answer from an application that doesn't read them.
    /// </summary>
    public bool AcceptsOffers { get; init; }

    /// <summary>
    /// Whether the sessions are for a relay, as in MoQT.NET.Relay. It takes the tracks that the other side offers and the namespaces that it announces,
    /// and tells it about the namespaces of others in place of <see cref="Namespaces"/>. Without a relay, nobody answers any of that.
    /// </summary>
    public bool IsForRelay { get; init; }

    /// <summary>
    /// The namespaces that the other side can ask for, to find out which tracks it could subscribe to. Without this, it's told that such questions aren't supported.
    /// Everyone who gets a session can see all of them, so leave out what only some may know. A subscription to a track works either way.
    /// </summary>
    public PublishedNamespaces? Namespaces { get; init; }

    /// <summary>
    /// The websites whose pages can connect, like https://example.com. All other pages are refused, also those of the application itself.
    /// Clients that aren't browsers don't name a website, and can always connect. Only for listening.
    /// </summary>
    /// <remarks>
    /// If this isn't set, <see cref="MoqtListener.IsOriginAllowed"/> decides, and without that no page can connect. An empty list allows none either way.
    /// </remarks>
    /// <exception cref="ArgumentException">One of them isn't what a browser sends: a scheme, a host and maybe a port, without a slash at the end.</exception>
    public IReadOnlyList<string>? AllowedOrigins
    {
        get;
        init
        {
            foreach (string origin in value ?? [])
            {
                if (!Uri.TryCreate(origin, UriKind.Absolute, out Uri? uri) || uri.GetLeftPart(UriPartial.Authority) != origin || uri.UserInfo.Length > 0 || !Ascii.IsValid(origin))
                {
                    throw new ArgumentException($"{origin} isn't an origin like https://example.com, in lower case and without a slash at the end.", nameof(value));
                }
            }

            field = value is null ? null : [.. value];
        }
    }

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
    /// The most clients that can be connected at once, over plain QUIC and WebTransport together, or null for no limit, which is the default.
    /// A client counts from the moment its address is known until its connection has fully closed, a handshake that fails or times out included.
    /// One over the limit is refused like one over <see cref="ListenBacklog"/>. A public server should set it, because each client costs memory,
    /// see <see cref="MaxUnreadBytes"/>. It can be 1 or more. Only for servers.
    /// </summary>
    public int? MaxSessions
    {
        get;
        init
        {
            if (value is { } limit)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
            }

            field = value;
        }
    }

    /// <summary>
    /// The most clients that can be connected at once from one address, or null for no limit, which is the default. An IPv6 client counts against
    /// its /64, so one machine can't get around it. In every other way it is like <see cref="MaxSessions"/>. People behind one office or mobile
    /// network share an address, so leave room above the clients you expect from a single one. It can be 1 or more. Only for servers.
    /// </summary>
    public int? MaxSessionsPerAddress
    {
        get;
        init
        {
            if (value is { } limit)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
            }

            field = value;
        }
    }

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
    /// How many requests the other side can have open at once, from 1 to 65,535. Each track that it subscribes to or offers is one, and each question for namespaces. The default is 256.
    /// It counts for the memory that <see cref="MaxUnreadBytes"/> is about. A browser needs one more for its session.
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
    /// A browser has up to three more of its own. It can be 2 to 65,535, and the default is 256.
    /// It counts for the memory that <see cref="MaxUnreadBytes"/> is about.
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
    /// <remarks>
    /// Each group is a stream of its own, and over a long distance each takes about a round trip or more, so larger groups are faster. A larger value
    /// helps one fast track only on a line much faster than the track: at a 100 ms round trip (measured with a 16 MiB <see cref="MaxUnreadBytes"/>),
    /// groups of 2 MiB got 68 Mbit/s with 64 KiB, 117 with 256 KiB and 137 with 1 MiB, and groups of 1.2 MB got 45, 88 and 94. On a 200 Mbit/s line,
    /// those of 1.2 MB got no faster. Raise <see cref="StreamWindow"/> first, which helps more.
    /// It costs memory, which matters most for a server that anybody can connect to. With 256 KiB, a client can make MoQT.NET hold 132 MiB for its
    /// session instead of 36, and with 1 MiB 516. That's MoQT.NET's own memory; MsQuic holds more besides, see <see cref="MaxUnreadBytes"/>.
    /// </remarks>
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
    /// How much more can arrive on a whole connection before the application reads it, from 64 KiB. The default is 4 MiB.
    /// The other side can make MoQT.NET hold as much as that and <see cref="MaxUnreadBytesPerStream"/> for each stream that it can have open,
    /// 36 MiB for each session with the defaults. That's the memory MoQT.NET itself holds. MsQuic keeps its own received memory as well, which is
    /// native and grows with this setting, so the process can hold more. A smaller value lowers both; fewer streams lower only MoQT.NET's part.
    /// A connection with a long delay needs more to be fast: this value divided by the round trip is the ceiling, about 335 Mbit/s at 100 ms, so
    /// raise it for hundreds of Mbit/s over a single far connection.
    /// </summary>
    public int MaxUnreadBytes
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 64 << 10);
            field = value;
        }
    } = 4 << 20;

    /// <summary>
    /// How much the other side can send on a new stream before it hears from this one. Each group is a stream of its own.
    /// The default is 256 KiB, and it has to be a power of two from 4 KiB. It can't be larger than <see cref="MaxUnreadBytes"/>.
    /// </summary>
    /// <remarks>
    /// An object that fits arrives at once, and a larger one takes a round trip more, or several. The window then grows by itself.
    /// For one fast track over a long distance, raise this before <see cref="MaxUnreadBytesPerStream"/>: at a 100 ms round trip (with a 16 MiB
    /// <see cref="MaxUnreadBytes"/>), a 1 MiB window about doubled the speed of a track with groups of 1.2 MB.
    /// With large windows, fewer groups can wait at the same time. If those that wait to be read take up all of <see cref="MaxUnreadBytes"/>, nothing
    /// else arrives in the session, not even the rest of the group that is being read. With the defaults, 16 large groups can do that, and a 1 MiB
    /// window leaves room for only 4, so raise <see cref="MaxUnreadBytes"/> with it if the application leaves groups unread.
    /// </remarks>
    public int StreamWindow
    {
        get;
        init
        {
            if (value < 4 << 10 || !BitOperations.IsPow2(value))
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, $"{nameof(StreamWindow)} has to be a power of two, from 4096.");
            }

            field = value;
        }
    } = 256 << 10;

    /// <summary>How this side finds out how fast it can send. The default is <see cref="CongestionControl.Cubic"/>.</summary>
    public CongestionControl CongestionControl
    {
        get;
        init => field = Enum.IsDefined(value) ? value : throw new ArgumentOutOfRangeException(nameof(value), value, message: null);
    }

    /// <summary>
    /// How long streams and datagrams wait for a message that they have overtaken, or for streams that were opened before them. The default is 5 seconds.
    /// After that, objects are dropped if nothing says which track they belong to. It can be 0 to about 24 days.
    /// </summary>
    public TimeSpan ReorderingTimeout
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeZero: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long to wait at most for the last groups of a track that its publisher has ended. The default is a minute, and it can be 0 to about 24 days.
    /// How long it is depends on how old the track's data can be, and it's at least <see cref="ReorderingTimeout"/>, unless this is shorter.
    /// </summary>
    public TimeSpan DrainTimeout
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeZero: true);
            field = value;
        }
    } = TimeSpan.FromMinutes(1);

    /// <summary>
    /// How long a live track's streams keep arriving after the application has stopped reading it, before this side refuses them so they can't
    /// hold up the session's other tracks. The default is 2 seconds, and it can be 0 to about 24 days. It never acts sooner than the track's own
    /// delivery timeout, because until then the data isn't stale, and it never acts while a read is waiting for the next group. A reader that
    /// pauses or starts late and comes back within the timeout misses nothing; one that comes back later has missed the groups that were refused
    /// and takes the track up again from the next group that starts. It's only for live tracks; a complete track's streams wait for their reader.
    /// </summary>
    public TimeSpan UnreadTrackTimeout
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeZero: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(2);

    /// <summary>
    /// How long disposing of a session waits at most for subscribers that don't say whether they have the end of a track.
    /// After that, a browser has as long again to take the reason why the session ends.
    /// The default is 5 seconds. It can be 0 to about 24 days, and with 0 they can lose the end.
    /// </summary>
    public TimeSpan CloseTimeout
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeZero: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(5);

    /// <summary>How many requests for a track can wait for the application, and how many offers can be open. Any others are refused. The default is 1000.</summary>
    public int MaxPendingRequests
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            field = value;
        }
    } = 1000;

    /// <summary>
    /// How many namespaces the other side can have at once when you look for them with <see cref="MoqtSession.FindNamespacesAsync"/>, because this side
    /// remembers them. With more, the search fails. The default is 10,000.
    /// </summary>
    public int MaxFoundNamespaces
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            field = value;
        }
    } = 10_000;

    /// <summary>
    /// When the other side can try again after <see cref="MaxPendingRequests"/> was reached. The default is a second.
    /// It can be 0 to about 24 days, or <see cref="Timeout.InfiniteTimeSpan"/> to tell it not to.
    /// </summary>
    public TimeSpan RetryAfter
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeZero: true, canBeInfinite: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The largest object that a <see cref="SubscribedTrack"/> takes, in bytes, because it's in memory as a whole. A larger one counts as missing.
    /// If the publisher splits its groups into subgroups, the objects that are being read at the same time share this.
    /// The default is 64 MiB, and it can be 1 byte to about 2 GiB.
    /// </summary>
    public int MaxObjectSize
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, Array.MaxLength);
            field = value;
        }
    } = 64 << 20;

    /// <summary>
    /// How many bytes of properties an object can have, from 0 to about 2 GiB. One with more ends the session. The default is 64 KiB.
    /// Each group that the application reads can take that much memory.
    /// </summary>
    public int MaxObjectPropertiesSize
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, Array.MaxLength);
            field = value;
        }
    } = 64 << 10;

    /// <summary>
    /// How many datagrams can wait in each of three places, from 0 to 65,536. The default is 256. With 0, none are sent, and those that arrive are dropped.
    /// To be sent on a connection: any others are dropped, and <see cref="PublishedTrack.TrySendDatagram"/> returns false.
    /// To be taken off a connection, and to be read on each track: the oldest are dropped. The memory of as many is kept for the next ones.
    /// </summary>
    public int MaxWaitingDatagrams
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, 65_536);
            field = value;
        }
    } = 256;

    /// <summary>
    /// How many bytes the headers of a WebTransport request or its answer can have, and what comes before them, from 1 KiB to about 2 GiB. The default is 16 KiB.
    /// With more, the connection ends.
    /// </summary>
    public int MaxRequestHeadersSize
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1 << 10);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, Array.MaxLength);
            field = value;
        }
    } = 16 << 10;

    /// <summary>What the limits inside a session are measured with. MsQuic has a clock of its own.</summary>
    internal TimeProvider Time { get; init; } = TimeProvider.System;

    /// <summary>
    /// How many streams can wait here for something. It's more than the other side can have open at once, because a stream that was reset
    /// makes room for another one over there, though it can still wait here.
    /// </summary>
    internal int MaxWaitingStreams => Math.Max(1000, 3 * (MaxInboundBidirectionalStreams + MaxInboundUnidirectionalStreams) / 2);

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

        if (StreamWindow > MaxUnreadBytes)
        {
            throw new ArgumentException($"{nameof(StreamWindow)} is {StreamWindow}, but it can't be larger than {nameof(MaxUnreadBytes)}, which is {MaxUnreadBytes}.");
        }
    }
}
