namespace MoQT.NET;

/// <summary>The other side broke the rules of MoQT, or didn't leave when it was asked to, so its session has to be closed.</summary>
internal sealed class SessionException(SessionError error, string message) : MoqtException(message, (ulong)error)
{
    public SessionError Error { get; } = error;
}
