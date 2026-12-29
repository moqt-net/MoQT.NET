namespace MoQT.NET.WebTransport;

/// <summary>Why this side ends an HTTP/3 connection.</summary>
internal enum HttpError : ulong
{
    /// <summary>RFC 9204, section 6, "Error Handling": the headers can't be read.</summary>
    QpackDecompressionFailed = 0x200,
}
