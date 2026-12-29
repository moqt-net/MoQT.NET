namespace MoQT.NET.WebTransport;

/// <summary>What a unidirectional stream is for, which its first number says.</summary>
internal enum HttpStreamType : ulong
{
    /// <summary>RFC 9114, section 6.2.1.</summary>
    Control = 0x0,

    /// <summary>RFC 9204, section 4.2, like the next one. Nothing on these matters here, because our settings allow no references to earlier headers.</summary>
    QpackEncoder = 0x2,

    QpackDecoder = 0x3,

    /// <summary>The WebTransport drafts, section "Unidirectional Streams".</summary>
    WebTransport = 0x54,
}
