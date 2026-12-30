namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Object Datagram".
public class ObjectDatagramTests
{
    [Theory]
    [InlineData("08070503aa", 3, null, "aa")] // The default priority.
    [InlineData("0c0705aabb", 0, null, "aabb")] // Object 0.
    [InlineData("0007050380aa", 3, 128, "aa")]
    [InlineData("0a070503aa", 3, null, "aa", ObjectStatus.Normal, "", true)]
    [InlineData("09070503022203aa", 3, null, "aa", ObjectStatus.Normal, "2203")] // An unknown property.
    [InlineData("070705800222038c", 0, 128, "8c", ObjectStatus.Normal, "2203", true)]
    [InlineData("0a070503", 3, null, "", ObjectStatus.Normal, "", true)]
    [InlineData("2807050300", 3, null, "", ObjectStatus.Normal)] // Section "Object Status": an empty object says that it's normal.
    [InlineData("290705030222" + "0300", 3, null, "", ObjectStatus.Normal, "2203")]
    [InlineData("2807050303", 3, null, "", ObjectStatus.EndOfGroup)]
    [InlineData("240705" + "80" + "04", 0, 128, "", ObjectStatus.EndOfTrack)]
    public void The_type_says_which_fields_there_are(
        string bytes, int id, int? priority, string payload, object? status = null, string properties = "", bool endsGroup = false)
    {
        var expected = new ObjectDatagram(
            TrackAlias: 7,
            GroupId: 5,
            (ulong)id,
            (byte?)priority,
            Convert.FromHexString(payload),
            (ObjectStatus?)status ?? ObjectStatus.Normal,
            Convert.FromHexString(properties),
            endsGroup);
        var writer = new MessageWriter();

        expected.Write(writer);

        Assert.Equal(bytes, Convert.ToHexStringLower(writer.Written));
        ObjectDatagram actual = ObjectDatagram.Read(writer.Written.ToArray())!.Value;
        Assert.Equal(payload, Convert.ToHexStringLower(actual.Payload.Span));
        Assert.Equal(properties, Convert.ToHexStringLower(actual.Properties.Span));
        Assert.Equal(expected, actual with { Payload = expected.Payload, Properties = expected.Properties });
    }

    [Fact]
    public void A_normal_object_can_be_empty_without_saying_so() =>
        Assert.Equal(ObjectStatus.Normal, ObjectDatagram.Read(Convert.FromHexString("08070503"))!.Value.Status);

    [Theory]
    [InlineData("")]
    [InlineData("80")]
    [InlineData("10070503", 0x200)] // Bit 4 is reserved.
    [InlineData("40070503", 0x200)] // Bits 6 and 7 have no meaning.
    [InlineData("8088070503", 0x200)]
    [InlineData("2a07050300", 0x200)] // A status and the end of the group.
    [InlineData("0907050300aa")] // Properties without any.
    [InlineData("2907050302220303", 0x202)] // Properties of an object that isn't normal.
    [InlineData("2807050301", 0x202)] // An unknown status.
    [InlineData("2807050300aa")] // A payload after a status.
    [InlineData("08")]
    [InlineData("0807")]
    [InlineData("080705")]
    [InlineData("00070503")]
    [InlineData("090705030222")]
    [InlineData("28070503")]
    public void Some_datagrams_break_a_rule(string bytes, ulong code = 0x201) =>
        Assert.Equal(code, Assert.Throws<SessionException>(() => ObjectDatagram.Read(Convert.FromHexString(bytes))).ErrorCode);

    // Section "Padding Datagrams": "The receiver MUST discard all data received in a padding datagram".
    [Fact]
    public void Padding_holds_no_object()
    {
        var writer = new MessageWriter();
        writer.WriteNumber(0x132B3E29);
        writer.WriteRaw(new byte[100]);

        Assert.Null(ObjectDatagram.Read(writer.Written.ToArray()));
    }

    [Theory]
    [InlineData("aa", "", false)]
    [InlineData("", "2203", false)]
    [InlineData("", "", true)]
    public void Only_a_normal_object_can_have_more_than_its_status(string payload, string properties, bool endsGroup)
    {
        var datagram = new ObjectDatagram(7, 5, 3, null, Convert.FromHexString(payload), ObjectStatus.EndOfGroup, Convert.FromHexString(properties), endsGroup);

        Assert.Throws<ArgumentException>(() => datagram.Write(new()));
    }
}
