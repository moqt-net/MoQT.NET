namespace MoQT.NET;

/// <summary>A request was refused or never answered. The session goes on.</summary>
public sealed class RequestException : MoqtException
{
    internal RequestException(RequestErrorMessage answer)
        : base($"The request failed with the error 0x{(ulong)answer.ErrorCode:x}: {answer.Reason}", (ulong)answer.ErrorCode) => Answer = answer;

    /// <summary>Why the request failed. It can be a code that isn't named here.</summary>
    public RequestError Error => Answer.ErrorCode;

    /// <summary>How long to wait before asking again, or null if that won't help.</summary>
    public TimeSpan? RetryInterval => Answer.RetryInterval;

    internal RequestErrorMessage Answer { get; }
}
