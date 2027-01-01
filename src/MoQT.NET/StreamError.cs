namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Stream Reset Error Codes": why a stream was cut off.</summary>
internal enum StreamError : ulong
{
    InternalError = 0x0,
    Cancelled = 0x1,
    DeliveryTimeout = 0x2,
    UnknownObjectStatus = 0x6, // Not in draft 23 any more.
    ExcessiveLoad = 0x9,
}
