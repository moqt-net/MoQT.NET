namespace MoQT.NET.WebTransport;

/// <summary>RFC 9114, section 7.2, "Frame Definitions".</summary>
internal enum HttpFrameType : ulong
{
    Data = 0x0,
    Headers = 0x1,
    CancelPush = 0x3,
    Settings = 0x4,
    PushPromise = 0x5,
    Goaway = 0x7,
    MaxPushId = 0xd,

    /// <summary>The WebTransport drafts, section "Bidirectional Streams". It isn't really a frame, because the rest of the stream belongs to it.</summary>
    WebTransportStream = 0x41,
}
