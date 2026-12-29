namespace MoQT.NET.Quic;

/// <summary>A QUIC call failed, or the connection has ended.</summary>
/// <param name="message">What happened.</param>
/// <param name="errorCode">The code the other side gave, if it ended things.</param>
/// <param name="inner">What caused it, if that was an error too.</param>
internal sealed class QuicException(string message, ulong? errorCode = null, Exception? inner = null) : MoqtException(message, errorCode, inner)
{
    /// <summary>Whether this side ended the connection itself.</summary>
    public bool IsLocal { get; init; }

    /// <summary>Whether a stream has ended because the other side closed the connection or it was lost.</summary>
    public bool IsConnectionLost { get; init; }
}
