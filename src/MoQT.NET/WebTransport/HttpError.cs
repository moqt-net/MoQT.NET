namespace MoQT.NET.WebTransport;

/// <summary>RFC 9114, section 8.1, "HTTP/3 Error Codes": why this side ends a connection or stops reading a stream.</summary>
internal enum HttpError : ulong
{
    NoError = 0x100,
    StreamCreationError = 0x103,
    ClosedCriticalStream = 0x104,
    FrameUnexpected = 0x105,
    FrameError = 0x106,
    ExcessiveLoad = 0x107,
    IdError = 0x108,
    SettingsError = 0x109,
    MissingSettings = 0x10a,
    RequestRejected = 0x10b,
    MessageError = 0x10e,

    /// <summary>RFC 9204, section 6, "Error Handling": the headers can't be read.</summary>
    QpackDecompressionFailed = 0x200,

    /// <summary>The WebTransport drafts, section "Buffering Incoming Streams and Datagrams": the stream belongs to a session that isn't there.</summary>
    WebTransportStreamRejected = 0x3994bd84,
}
