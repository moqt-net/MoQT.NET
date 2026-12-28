namespace MoQT.NET.Quic;

/// <summary>A QUIC call failed.</summary>
internal sealed class QuicException(string message) : Exception(message);
