using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

public class ErrorTests
{
    // Sections "Session Termination Error Codes" and "Request Error Codes": 0x3 is PROTOCOL_VIOLATION, and 0x10 is DOES_NOT_EXIST.
    public static TheoryData<Exception, ulong?> Errors => new()
    {
        { new SessionException(SessionError.ProtocolViolation, "It broke a rule."), 0x3 },
        { new RequestException(new(RequestError.DoesNotExist, "There is no such track.")), 0x10 },
        { new QuicException("The other side closed the connection.", errorCode: 0x4), 0x4 },
        { new QuicException("There was no answer."), null },
        { new MalformedTrackException("Two objects are the same."), null },
    };

    [Theory]
    [MemberData(nameof(Errors), DisableDiscoveryEnumeration = true)]
    public void An_application_can_catch_every_error_as_one_type(Exception error, ulong? code) =>
        Assert.Equal(code, Assert.IsAssignableFrom<MoqtException>(error).ErrorCode);
}
