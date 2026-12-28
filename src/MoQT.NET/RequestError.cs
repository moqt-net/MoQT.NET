namespace MoQT.NET;

/// <summary>Draft 18, section "REQUEST_ERROR", and draft 22, section "Request Error Codes": the ones that this library uses.</summary>
internal enum RequestError : ulong
{
    InternalError = 0x0,
    NotSupported = 0x3,
    GoingAway = 0x6,
    ExcessiveLoad = 0x9,
    DoesNotExist = 0x10,
    DuplicateSubscription = 0x19,
    Uninterested = 0x20,
    UnsupportedExtension = 0x33,
    Redirect = 0x34,
    InvalidFilter = 0x36,
}
