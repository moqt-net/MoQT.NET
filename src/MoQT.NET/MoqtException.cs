namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Session Termination Error Codes": why a session was closed.</summary>
internal enum SessionError : ulong
{
    NoError = 0x0,
    InternalError = 0x1,
    ProtocolViolation = 0x3,
    InvalidRequestId = 0x4,
    DuplicateTrackAlias = 0x5,
    InvalidPath = 0x8,
    MalformedPath = 0x9,
    GoawayTimeout = 0x10,
    InvalidAuthority = 0x19,
    MalformedAuthority = 0x1A,
}

/// <summary>Drafts 18 and 22, section "Malformed Tracks": a track that nobody can use, though its session goes on.</summary>
internal sealed class MalformedTrackException(string message) : Exception(message);

/// <summary>The other side broke the rules of MoQT, or didn't leave when it was asked to, so its session has to be closed.</summary>
internal sealed class MoqtException(SessionError error, string message) : Exception(message)
{
    public SessionError Error { get; } = error;
}
