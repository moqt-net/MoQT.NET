namespace MoQT.NET.Quic;

/// <summary>A QUIC call failed, or the connection has ended.</summary>
/// <param name="message">What happened.</param>
/// <param name="errorCode">The code the other side gave, if it ended things.</param>
internal sealed class QuicException(string message, ulong? errorCode = null) : Exception(message)
{
    public ulong? ErrorCode { get; } = errorCode;

    /// <summary>Whether this side ended the connection itself.</summary>
    public bool IsLocal { get; init; }
}
