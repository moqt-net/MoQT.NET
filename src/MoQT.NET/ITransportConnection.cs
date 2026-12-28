using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>What a session needs of a connection, whichever transport carries it.</summary>
internal interface ITransportConnection
{
    /// <summary>The draft both sides agreed on.</summary>
    MoqtDraft Draft { get; }

    /// <summary>Opens a stream, waiting for as long as the other side has too many open already.</summary>
    /// <param name="bidirectional">Whether the other side can send on it too.</param>
    /// <param name="priority">Streams with a higher priority send first.</param>
    /// <param name="cancellationToken">Gives up on opening the stream.</param>
    Task<ITransportStream> OpenStreamAsync(bool bidirectional, ushort priority, CancellationToken cancellationToken);

    /// <summary>Waits for the other side to open a stream. Fails with the reason when the connection has ended.</summary>
    Task<ITransportStream> AcceptStreamAsync(CancellationToken cancellationToken);

    /// <summary>Ends the connection, tells the other side why, and returns why it ended if that came first.</summary>
    Task<QuicException> CloseAsync(ulong errorCode);
}
