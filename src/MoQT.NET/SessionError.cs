namespace MoQT.NET;

/// <summary>
/// Section "Session Termination Error Codes": why a session was closed. Those from 0x200 are new in draft 23.
/// Before that, they were all PROTOCOL_VIOLATION, see <see cref="MoqtDraft.ToKnown"/>.
/// </summary>
internal enum SessionError : ulong
{
    NoError = 0x0,
    InternalError = 0x1,
    Unauthorized = 0x2,
    ProtocolViolation = 0x3,
    InvalidRequestId = 0x4,
    DuplicateTrackAlias = 0x5,
    InvalidPath = 0x8,
    MalformedPath = 0x9,
    GoawayTimeout = 0x10,
    InvalidAuthority = 0x19,
    MalformedAuthority = 0x1A,
    InvalidStreamHeader = 0x200,
    MalformedObject = 0x201,
    InvalidObjectStatus = 0x202,
    TruncatedObject = 0x203,
    MalformedMessage = 0x300,
    InvalidField = 0x301,
    InvalidTrackNamespace = 0x302,
    UnexpectedMessage = 0x303,
    RoleViolation = 0x304,
    InvalidParameter = 0x305,
    ClosedControlStream = 0x306,
    DeltaEncodingOverflow = 0x400,
    FieldLengthExceeded = 0x401,
}
