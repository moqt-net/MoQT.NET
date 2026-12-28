namespace MoQT.NET.Tests;

// Drafts 18 and 22, sections "SUBSCRIBE" to "REQUEST_ERROR". The bodies below come after a message's type and length.
public class RequestMessageTests
{
    private const string Track = "0201610162" + "0163"; // a-b--c

    private static readonly TrackName s_track = new(["a", "b"], "c");

    [Fact]
    public void Subscribe()
    {
        var message = new SubscribeMessage(RequestId: 2, s_track, new() { SubscriberPriority = 5 });

        Assert.Equal("03000b" + "02" + Track + "012005", Write(message.Write));
        SubscribeMessage read = SubscribeMessage.Read(Bytes("02" + Track + "012005"), MoqtDraft.Draft22);
        Assert.Equal((2ul, s_track, (byte?)5), (read.RequestId, read.Track, read.Parameters.SubscriberPriority));
    }

    [Fact]
    public void Subscribe_ok()
    {
        var message = new SubscribeOkMessage(TrackAlias: 7, new() { Expires = 9 }, Properties: [0x0e, 0x80]);

        Assert.Equal("040006" + "07" + "010809" + "0e80", Write(message.Write));
        SubscribeOkMessage read = SubscribeOkMessage.Read(Bytes("07" + "010809" + "0e10" + "0101ff"), MoqtDraft.Draft22);
        Assert.Equal((7ul, (ulong?)9), (read.TrackAlias, read.Parameters.Expires));
        Assert.Equal(Bytes("0e10" + "0101ff"), read.Properties);
    }

    [Fact]
    public void Publish()
    {
        var message = new PublishMessage(RequestId: 1, s_track, TrackAlias: 7, new() { Forward = false }, Properties: []);

        Assert.Equal("1d000c" + "01" + Track + "07" + "011000", Write(message.Write));
        PublishMessage read = PublishMessage.Read(Bytes("01" + Track + "07" + "011000"), MoqtDraft.Draft22);
        Assert.Equal((1ul, s_track, 7ul, (bool?)false), (read.RequestId, read.Track, read.TrackAlias, read.Parameters.Forward));
        Assert.Empty(read.Properties);
    }

    [Fact]
    public void Publish_ok()
    {
        Assert.Equal("070003" + "010809", Write(new PublishOkMessage(new() { Expires = 9 }).Write));
        Assert.Equal(9ul, PublishOkMessage.Read(Bytes("010809"), MoqtDraft.Draft22).Parameters.Expires);
    }

    // Only draft 18 has a priority in the answer to a PUBLISH. The other side would close the session.
    [Fact]
    public void A_parameter_that_a_message_cant_have_isnt_sent()
    {
        var message = new PublishOkMessage(new() { SubscriberPriority = 5 });

        message.Write(new MessageWriter(), MoqtDraft.Draft18);
        Assert.Throws<NotSupportedException>(() => message.Write(new MessageWriter(), MoqtDraft.Draft22));
    }

    // Section "Control Messages": a length that doesn't match the body is a protocol violation. A body can end with properties.
    [Theory]
    [InlineData("subscribe", "02" + Track + "00", "00")]
    [InlineData("publish ok", "00", "0200")] // Section "REQUEST_OK": this one can't have properties.
    [InlineData("subscribe ok", "07" + "00", "0e")] // A property without its value.
    [InlineData("publish", "01" + Track + "07" + "00", "0105aa")]
    public void A_body_has_to_have_the_length_of_its_fields(string message, string fields, string extra)
    {
        Read(fields);

        Assert.Equal(SessionError.ProtocolViolation, Assert.Throws<MoqtException>(() => Read(fields + extra)).Error);
        Assert.Equal(SessionError.ProtocolViolation, Assert.Throws<MoqtException>(() => Read(fields[..^2])).Error);

        object Read(string body) => message switch
        {
            "subscribe" => SubscribeMessage.Read(Bytes(body), MoqtDraft.Draft22),
            "subscribe ok" => SubscribeOkMessage.Read(Bytes(body), MoqtDraft.Draft22),
            "publish" => PublishMessage.Read(Bytes(body), MoqtDraft.Draft22),
            _ => PublishOkMessage.Read(Bytes(body), MoqtDraft.Draft22),
        };
    }

    private static byte[] Bytes(string hex) => Convert.FromHexString(hex);

    private static string Write(Action<MessageWriter, MoqtDraft> write)
    {
        var writer = new MessageWriter();
        write(writer, MoqtDraft.Draft22);
        return Convert.ToHexStringLower(writer.Written);
    }
}
