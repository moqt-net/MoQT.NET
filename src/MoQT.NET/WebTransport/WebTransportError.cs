namespace MoQT.NET.WebTransport;

/// <summary>The WebTransport drafts, section "Resetting Data Streams": the codes of an application, like MoQT, get a range of their own among those of HTTP/3.</summary>
internal static class WebTransportError
{
    private const ulong First = 0x52e4a40fa8db;
    private const ulong Last = 0x52e5ac983162;

    /// <summary>HTTP/3 keeps every 31st code for itself, and those are left out.</summary>
    public static ulong ToHttp(ulong code) => First + (uint)code + ((uint)code / 0x1e);

    /// <summary>Returns null for a code that isn't in the range.</summary>
    public static ulong? FromHttp(ulong? code) =>
        code is >= First and <= Last && (code - 0x21) % 0x1f != 0 ? code - First - ((code - First) / 0x1f) : null;
}
