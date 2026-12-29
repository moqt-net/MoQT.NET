namespace MoQT.NET;

/// <summary>A web page tried to connect, and its website isn't allowed to.</summary>
public sealed class OriginRefusedException : MoqtException
{
    internal OriginRefusedException(string origin)
        : base($"A page of {WebTransport.WebTransportHandshake.Shorten(origin)} tried to connect, and its origin isn't allowed.") => Origin = origin;

    /// <summary>The website, like https://example.com. It's whatever the client sent, but only has printable ASCII characters.</summary>
    public string Origin { get; }
}
