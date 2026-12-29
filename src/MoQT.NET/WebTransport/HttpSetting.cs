namespace MoQT.NET.WebTransport;

/// <summary>What the sides of an HTTP/3 connection tell each other first.</summary>
internal enum HttpSetting : ulong
{
    /// <summary>RFC 9114, section 7.2.4.1: how large the headers of a request can be.</summary>
    MaxFieldSectionSize = 0x6,

    /// <summary>RFC 9220, section 3: the server takes CONNECT requests with a protocol.</summary>
    EnableConnectProtocol = 0x8,

    /// <summary>RFC 9297, section 2.1.1.</summary>
    Datagram = 0x33,

    /// <summary>WebTransport over HTTP/3, draft 02, which Chrome and Firefox speak.</summary>
    WebTransport02 = 0x2b603742,

    /// <summary>Drafts 07 to 12, which Safari speaks.</summary>
    WebTransport07 = 0xc671706a,
}
