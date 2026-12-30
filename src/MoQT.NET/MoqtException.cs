namespace MoQT.NET;

/// <summary>The connection failed, the other side refused something, or it broke the rules of MoQT.</summary>
public class MoqtException : Exception
{
    internal MoqtException(string message, ulong? errorCode = null, Exception? inner = null)
        : base(message, inner) => ErrorCode = errorCode;

    /// <summary>The code that the drafts have for the error, or null if there is none, as when nobody answers.</summary>
    /// <remarks>
    /// The drafts have separate codes for sessions, requests and streams, and one number can mean something else in each.
    /// A <see cref="RequestException"/> always has the code of a request.
    /// If this side found that the other one broke a rule, it's the code of draft 23, which has one for each kind of mistake. In a session
    /// with an older draft, the other side gets the general one of that draft instead, which is 3.
    /// </remarks>
    public ulong? ErrorCode { get; }
}
