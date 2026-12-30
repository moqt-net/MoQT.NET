namespace MoQT.NET.Tests;

public class MessageTests
{
    // Drafts 18 and 22, section "Control Messages": the type, 16 bits for the length of the body, then the body.
    [Fact]
    public void A_message_starts_with_its_type_and_length()
    {
        var writer = new MessageWriter();

        writer.Begin(0x2F00);
        writer.WriteNumber(300);
        writer.WriteString("é");
        writer.End();
        writer.Begin(0x3);
        writer.End();

        Assert.Equal("af000005812c02c3a9" + "030000", Convert.ToHexStringLower(writer.Written));
    }

    // Draft 23, section "Control Messages": the length is a variable-length integer, not 16 bits.
    [Fact]
    public void A_draft_23_message_has_its_length_as_a_variable_length_integer()
    {
        var writer = new MessageWriter(Drafts.Get(23));

        writer.Begin(0x2F00);
        writer.WriteNumber(300);
        writer.WriteString("é");
        writer.End();
        writer.Begin(0x3);
        writer.End();

        Assert.Equal("af0005812c02c3a9" + "0300", Convert.ToHexStringLower(writer.Written));
    }

    [Fact]
    public void A_long_message_makes_the_writer_grow()
    {
        var writer = new MessageWriter();

        writer.Begin(0x3);
        writer.WriteString(new string('a', 60_000));
        writer.End();

        Assert.Equal(3 + 3 + 60_000, writer.Written.Length);
        Assert.Equal("03ea63c0ea6061", Convert.ToHexStringLower(writer.Written[..7]));
        Assert.Throws<OverflowException>(() =>
        {
            writer.Begin(0x3);
            writer.WriteString(new string('a', 65_536));
            writer.End();
        });
    }

    // Drafts 18 and 22, section "Key-Value-Pair Structure": "The maximum length of a value is 2^16-1 bytes".
    [Theory]
    [InlineData(65_535, true)]
    [InlineData(65_536, false)]
    public void A_value_has_a_limit(int length, bool isAllowed)
    {
        var writer = new MessageWriter();
        writer.WriteKey(1);
        writer.WriteBytes(new byte[length]);

        Exception? error = Record.Exception(() => new MessageReader(writer.Written).SkipProperties());

        Assert.Equal(isAllowed ? null : 0x401ul, (error as SessionException)?.ErrorCode);
    }

    // Section "Track and Object Properties": "A Track or Object MUST NOT contain more than one instance" of a property this library knows.
    [Fact]
    public void A_known_property_cant_be_there_twice()
    {
        var writer = new MessageWriter();
        writer.WriteKey((ulong)PropertyType.ObjectDeliveryTimeout);
        writer.WriteNumber(0);
        writer.WriteKey((ulong)PropertyType.ObjectDeliveryTimeout); // The same key again, as a difference of 0.
        writer.WriteNumber(0);

        Assert.Throws<MalformedTrackException>(() => new MessageReader(writer.Written).SkipProperties());
    }

    // Section "Track and Object Properties": a receiver "MUST allow multiple instances" of a property this library doesn't know.
    [Fact]
    public void An_unknown_property_can_repeat()
    {
        var writer = new MessageWriter();
        writer.WriteKey(0x20);
        writer.WriteNumber(0);
        writer.WriteKey(0x20);
        writer.WriteNumber(0);

        Assert.Null(Record.Exception(() => new MessageReader(writer.Written).SkipProperties()));
    }

    // Section "Track and Object Properties": a track-only property "received as an Object Property" makes the track malformed.
    [Fact]
    public void A_track_only_property_cant_be_on_an_object()
    {
        var writer = new MessageWriter();
        writer.WriteKey((ulong)PropertyType.DefaultPublisherPriority);
        writer.WriteNumber(5);

        Assert.Null(Record.Exception(() => new MessageReader(writer.Written).SkipProperties()));
        Assert.Throws<MalformedTrackException>(() => new MessageReader(writer.Written).SkipProperties(onObject: true));
    }

    // Section "Mandatory Track Properties": "Grease values in this range are not Mandatory Track Properties."
    [Theory]
    [InlineData(0x4001, true)] // An unknown mandatory property.
    [InlineData(0x401d, false)] // 0x7f * 128 + 0x9d: a grease value in the mandatory range.
    public void A_grease_value_isnt_a_mandatory_property(ulong key, bool isMandatory)
    {
        var writer = new MessageWriter();
        writer.WriteKey(key);
        writer.WriteBytes([]);

        Assert.Equal(isMandatory, new MessageReader(writer.Written).SkipProperties());
    }

    // Drafts 18 and 22, section "Key-Value-Pair Structure": each type is the difference from the one before.
    [Fact]
    public void Keys_are_stored_as_differences()
    {
        var writer = new MessageWriter();
        writer.Begin(0x3);
        writer.WriteKey(5);
        writer.WriteKey(5);
        writer.WriteKey(ulong.MaxValue);
        writer.End();
        Assert.Throws<OverflowException>(() => writer.WriteKey(4)); // Out of order.

        var reader = new MessageReader(writer.Written[3..]);

        Assert.Equal(5ul, reader.ReadKey());
        Assert.Equal(5ul, reader.ReadKey());
        Assert.Equal(ulong.MaxValue, reader.ReadKey());
        Assert.True(reader.IsAtEnd);
    }

    // The same section: these are the ways a sequence of pairs can be broken.
    [Theory]
    [InlineData("ffffffffffffffffff0001", 0x400)] // The second key would be 2^64.
    [InlineData("01", 0x300)] // A key without its value.
    [InlineData("0105616263", 0x300)] // A value of 5 bytes with 3 there.
    [InlineData("01ffffffffffffffffff", 0x300)] // A value of 2^64 - 1 bytes.
    public void Broken_pairs_break_a_rule(string body, ulong code)
    {
        SessionException error = Assert.Throws<SessionException>(() =>
        {
            var reader = new MessageReader(Convert.FromHexString(body));
            while (!reader.IsAtEnd)
            {
                reader.SkipValue(reader.ReadKey());
            }
        });

        Assert.Equal(code, error.ErrorCode);
    }
}
