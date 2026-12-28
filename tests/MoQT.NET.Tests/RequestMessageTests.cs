namespace MoQT.NET.Tests;

// Drafts 18 and 22, sections "SUBSCRIBE" to "PUBLISH_DONE". The bodies below come after a message's type and length.
public class RequestMessageTests
{
    private const string Track = "0201610162" + "0163"; // a-b--c

    private static readonly TrackName s_track = new(["a", "b"], "c");

    [Fact]
    public void Subscribe()
    {
        var message = new SubscribeMessage(RequestId: 2, s_track, new() { SubscriberPriority = 5 });

        Assert.Equal("03000b" + "02" + Track + "012005", Write(message.Write));
        var read = SubscribeMessage.Read(Bytes("02" + Track + "012005"), MoqtDraft.Draft22);
        Assert.Equal((2ul, s_track, (byte?)5), (read.RequestId, read.Track, read.Parameters.SubscriberPriority));
    }

    [Fact]
    public void Subscribe_ok()
    {
        var message = new SubscribeOkMessage(TrackAlias: 7, new() { Expires = 9 }, Properties: [0x0e, 0x80]);

        Assert.Equal("040006" + "07" + "010809" + "0e80", Write(message.Write));
        var read = SubscribeOkMessage.Read(Bytes("07" + "010809" + "0e10" + "0101ff"), MoqtDraft.Draft22);
        Assert.Equal((7ul, (ulong?)9), (read.TrackAlias, read.Parameters.Expires));
        Assert.Equal(Bytes("0e10" + "0101ff"), read.Properties);
    }

    [Fact]
    public void Publish()
    {
        var message = new PublishMessage(RequestId: 1, s_track, TrackAlias: 7, new() { Forward = false }, Properties: []);

        Assert.Equal("1d000c" + "01" + Track + "07" + "011000", Write(message.Write));
        var read = PublishMessage.Read(Bytes("01" + Track + "07" + "011000"), MoqtDraft.Draft22);
        Assert.Equal((1ul, s_track, 7ul, (bool?)false), (read.RequestId, read.Track, read.TrackAlias, read.Parameters.Forward));
        Assert.Empty(read.Properties);
    }

    [Fact]
    public void Publish_ok()
    {
        Assert.Equal("070003" + "010809", Write((writer, draft) => new RequestOkMessage(new() { Expires = 9 }).Write(writer, draft, ParameterScope.PublishOk)));
        Assert.Equal(9ul, RequestOkMessage.Read(Bytes("010809"), MoqtDraft.Draft22, ParameterScope.PublishOk).Parameters.Expires);
    }

    // Only draft 18 has a priority in the answer to a PUBLISH. The other side would close the session.
    [Fact]
    public void A_parameter_that_a_message_cant_have_isnt_sent()
    {
        var message = new RequestOkMessage(new() { SubscriberPriority = 5 });

        message.Write(new MessageWriter(), MoqtDraft.Draft18, ParameterScope.PublishOk);
        Assert.Throws<NotSupportedException>(() => message.Write(new MessageWriter(), MoqtDraft.Draft22, ParameterScope.PublishOk));
    }

    [Fact]
    public void Request_error()
    {
        var message = new RequestErrorMessage(RequestError.DoesNotExist, Reason: "no");

        Assert.Equal("050005" + "1000" + "026e6f", Write((writer, _) => message.Write(writer)));
        Assert.Equal(message, RequestErrorMessage.Read(Bytes("1000" + "026e6f"), isServer: true));
    }

    // Section "REQUEST_ERROR": the interval is in milliseconds, "plus one. If the value is 0, the request SHOULD NOT be retried."
    [Theory]
    [InlineData("00", null)]
    [InlineData("01", 0L)]
    [InlineData("83e9", 1000L)]
    public void Request_error_says_when_to_try_again(string interval, long? milliseconds)
    {
        var message = new RequestErrorMessage(RequestError.ExcessiveLoad, "", milliseconds is { } time ? TimeSpan.FromMilliseconds(time) : null);
        string body = "09" + interval + "00";

        Assert.Equal($"05{body.Length / 2:x4}{body}", Write((writer, _) => message.Write(writer)));
        Assert.Equal(message, RequestErrorMessage.Read(Bytes(body), isServer: true));
    }

    // More than 29,000 years, which is all that a TimeSpan can hold, is a valid interval too.
    [Fact]
    public void Request_error_can_have_any_interval() =>
        Assert.InRange(
            RequestErrorMessage.Read(Bytes("09" + "ffffffffffffffffff" + "00"), isServer: true).RetryInterval!.Value,
            TimeSpan.FromDays(10_000_000),
            TimeSpan.MaxValue);

    // Section "GOAWAY": "The maximum length of the New Session URI is 8,192 bytes."
    [Theory]
    [InlineData(8192, true)]
    [InlineData(8193, false)]
    public void Goaway_has_a_uri_of_limited_length(int length, bool isValid)
    {
        var body = new MessageWriter();
        body.WriteString(new string('a', length));
        body.WriteNumber(0);

        Exception? error = Record.Exception(() => GoawayMessage.Read(body.Written, isServer: false));

        Assert.Equal(isValid ? null : SessionError.ProtocolViolation, (error as SessionException)?.Error);
    }

    // Section "Redirect Structure": "Present only when Error Code is REDIRECT."
    [Fact]
    public void Request_error_with_a_redirect()
    {
        var message = new RequestErrorMessage(RequestError.Redirect, Reason: "", RetryInterval: TimeSpan.Zero, new Redirect("moqt://a", s_track));
        const string Body = "3401" + "00" + "086d6f71743a2f2f61" + Track;

        Assert.Equal("050013" + Body, Write((writer, _) => message.Write(writer)));
        Assert.Equal(message, RequestErrorMessage.Read(Bytes(Body), isServer: false));
        SessionException violation = Assert.Throws<SessionException>(() => RequestErrorMessage.Read(Bytes(Body), isServer: true));
        Assert.Equal(SessionError.ProtocolViolation, violation.Error); // Only a client can be sent to another URI.
    }

    [Fact]
    public void Publish_done()
    {
        var message = new PublishDoneMessage(PublishDoneStatus.TrackEnded, StreamCount: 300, Reason: "end");

        Assert.Equal("0b0007" + "02812c" + "03656e64", Write((writer, _) => message.Write(writer)));
        Assert.Equal(message, PublishDoneMessage.Read(Bytes("02812c" + "03656e64")));
    }

    // Section "Control Messages": a length that doesn't match the body is a protocol violation. A body can end with properties.
    [Theory]
    [InlineData("subscribe", "02" + Track + "00", "00")]
    [InlineData("publish ok", "00", "0200")] // Section "REQUEST_OK": this one can't have properties.
    [InlineData("error", "1000" + "00", "00")]
    [InlineData("done", "0200" + "00", "00")]
    [InlineData("subscribe ok", "07" + "00", "0e")] // A property without its value.
    [InlineData("publish", "01" + Track + "07" + "00", "0105aa")]
    public void A_body_has_to_have_the_length_of_its_fields(string message, string fields, string extra)
    {
        Read(fields);

        Assert.Equal(SessionError.ProtocolViolation, Assert.Throws<SessionException>(() => Read(fields + extra)).Error);
        Assert.Equal(SessionError.ProtocolViolation, Assert.Throws<SessionException>(() => Read(fields[..^2])).Error);

        object Read(string body) => message switch
        {
            "subscribe" => SubscribeMessage.Read(Bytes(body), MoqtDraft.Draft22),
            "subscribe ok" => SubscribeOkMessage.Read(Bytes(body), MoqtDraft.Draft22),
            "publish" => PublishMessage.Read(Bytes(body), MoqtDraft.Draft22),
            "publish ok" => RequestOkMessage.Read(Bytes(body), MoqtDraft.Draft22, ParameterScope.PublishOk),
            "error" => RequestErrorMessage.Read(Bytes(body), isServer: false),
            _ => PublishDoneMessage.Read(Bytes(body)),
        };
    }

    // Section "Reason Phrase Structure": "a maximum value of 1024 bytes".
    [Theory]
    [InlineData(1024, true)]
    [InlineData(1025, false)]
    public void A_reason_has_at_most_1024_bytes(int length, bool isAllowed)
    {
        var writer = new MessageWriter();
        writer.WriteNumber(2);
        writer.WriteNumber(0);
        writer.WriteString(new string('a', length));

        Exception? error = Record.Exception(() => PublishDoneMessage.Read(writer.Written));

        Assert.Equal(isAllowed ? null : SessionError.ProtocolViolation, (error as SessionException)?.Error);
        Assert.Equal(1024 + 7, Write((other, _) => new PublishDoneMessage(PublishDoneStatus.TrackEnded, 0, new string('a', length)).Write(other)).Length / 2);
    }

    [Fact]
    public void A_reason_is_cut_between_two_characters()
    {
        var writer = new MessageWriter();
        writer.WriteReason("a" + new string('é', 512));

        Assert.Equal(new string('é', 511), new MessageReader(writer.Written).ReadReason()[1..]);
    }

    // Draft 22, section "Range Filters": they "are only allowed if the setup option MAX_FILTER_RANGES is non-zero", and we don't send it.
    [Fact]
    public void Range_filters_fail_the_request_and_not_the_session()
    {
        SubscribeMessage.Read(Bytes("02" + Track + "00"), MoqtDraft.Draft22).Parameters.ThrowIfUnsupported();
        var message = SubscribeMessage.Read(Bytes("02" + Track + "01" + "2503000005"), MoqtDraft.Draft22);

        RequestException error = Assert.Throws<RequestException>(message.Parameters.ThrowIfUnsupported);

        Assert.Equal((RequestError.InvalidFilter, null), (error.Error.ErrorCode, error.Error.RetryInterval));
    }

    private static byte[] Bytes(string hex) => Convert.FromHexString(hex);

    private static string Write(Action<MessageWriter, MoqtDraft> write)
    {
        var writer = new MessageWriter();
        write(writer, MoqtDraft.Draft22);
        return Convert.ToHexStringLower(writer.Written);
    }
}
