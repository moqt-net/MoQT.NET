using System.Net;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>What a session needs of a connection, whichever transport carries it.</summary>
internal interface ITransportConnection
{
    /// <summary>The draft both sides agreed on.</summary>
    MoqtDraft Draft { get; }

    /// <summary>The address that a client asked for before the session began. Over plain QUIC it's null, because the setup message has it.</summary>
    Uri? RequestedAddress => null;

    /// <summary>The website whose page connected, or null.</summary>
    string? Origin => null;

    /// <summary>The network address that a client connects from, at the start. Null on the client's side.</summary>
    IPAddress? RemoteAddress => null;

    /// <summary>How many bytes a datagram can hold now. It changes with the network path.</summary>
    int MaxDatagramSize { get; }

    /// <summary>
    /// The datagrams that have arrived. If too many wait, the oldest are dropped. Whoever reads one gives its memory back to <see cref="Pool"/>.
    /// </summary>
    ChannelReader<ReadOnlyMemory<byte>> Datagrams { get; }

    /// <summary>Where the memory of those datagrams comes from.</summary>
    DatagramPool Pool { get; }

    /// <summary>Opens a stream, waiting for as long as the other side has too many open already.</summary>
    /// <param name="bidirectional">Whether the other side can send on it too.</param>
    /// <param name="priority">Streams with a higher priority send first.</param>
    /// <param name="cancellationToken">Gives up on opening the stream.</param>
    Task<ITransportStream> OpenStreamAsync(bool bidirectional, ushort priority, CancellationToken cancellationToken);

    /// <summary>Waits for the other side to open a stream. Fails with the reason when the connection has ended.</summary>
    Task<ITransportStream> AcceptStreamAsync(CancellationToken cancellationToken);

    /// <summary>Sends a copy of the bytes, which can get lost on the way. Returns false if it's clear by now that they won't arrive.</summary>
    /// <param name="bytes">At most <see cref="MaxDatagramSize"/> of them. Longer ones are dropped.</param>
    /// <param name="maxWait">If others have waited longer than this to be sent, these are dropped.</param>
    bool TrySendDatagram(ReadOnlySpan<byte> bytes, TimeSpan maxWait);

    /// <summary>What the connection has done so far. After its end, that stays as it was.</summary>
    MoqtStatistics GetStatistics();

    /// <summary>Ends the connection, tells the other side why, and returns why it ended if that came first.</summary>
    Task<QuicException> CloseAsync(ulong errorCode);
}
