namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Session Termination Error Codes": why a session was closed.</summary>
internal enum SessionError : ulong
{
    ProtocolViolation = 0x3,
}

/// <summary>The other side broke the rules of MoQT, so its session has to be closed.</summary>
internal sealed class MoqtException(SessionError error, string message) : Exception(message)
{
    public SessionError Error { get; } = error;
}
