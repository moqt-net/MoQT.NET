namespace MoQT.NET.WebTransport;

/// <summary>The other side broke the rules of HTTP/3, so the connection has to be closed.</summary>
internal sealed class HttpException(HttpError error, string message) : MoqtException(message, (ulong)error)
{
    public HttpError Error { get; } = error;
}
