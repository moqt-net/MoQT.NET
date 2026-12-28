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

        Assert.Equal(isAllowed ? null : SessionError.ProtocolViolation, (error as SessionException)?.Error);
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
    [InlineData("ffffffffffffffffff0001")] // The second key would be 2^64.
    [InlineData("01")] // A key without its value.
    [InlineData("0105616263")] // A value of 5 bytes with 3 there.
    [InlineData("01ffffffffffffffffff")] // A value of 2^64 - 1 bytes.
    public void Broken_pairs_are_a_protocol_violation(string body)
    {
        SessionException error = Assert.Throws<SessionException>(() =>
        {
            var reader = new MessageReader(Convert.FromHexString(body));
            while (!reader.IsAtEnd)
            {
                reader.SkipValue(reader.ReadKey());
            }
        });

        Assert.Equal(SessionError.ProtocolViolation, error.Error);
    }
}
