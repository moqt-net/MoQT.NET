namespace MoQT.NET;

/// <summary>A request failed, and the session goes on.</summary>
internal sealed class RequestException(RequestErrorMessage error)
    : Exception($"The request failed with the error 0x{(ulong)error.ErrorCode:x}: {error.Reason}")
{
    public RequestErrorMessage Error { get; } = error;
}
