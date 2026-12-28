namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Variable-Length Integers".
public class VariableIntegerTests
{
    // The table "Example Integer Encodings".
    [Theory]
    [InlineData("25", 37)]
    [InlineData("8025", 37)]
    [InlineData("bbbd", 15_293)]
    [InlineData("ed7f3e7d", 226_442_877)]
    [InlineData("faa1a0e403d8", 2_893_212_287_960)]
    [InlineData("fc8998abc66bc0", 151_288_809_941_952)]
    [InlineData("fefa318fa8e3ca11", 70_423_237_261_249_041)]
    [InlineData("ffffffffffffffffff", ulong.MaxValue)]
    public void Reads_the_examples(string encoded, ulong expected)
    {
        byte[] bytes = Convert.FromHexString(encoded);

        Assert.True(VariableInteger.TryRead([.. bytes, 0xAB], out ulong value, out int length));
        Assert.Equal(expected, value);
        Assert.Equal(bytes.Length, length);
    }

    // The ranges in the table "Summary of Integer Encodings".
    [Theory]
    [InlineData(0, "00")]
    [InlineData(127, "7f")]
    [InlineData(128, "8080")]
    [InlineData(16_383, "bfff")]
    [InlineData(16_384, "c04000")]
    [InlineData(2_097_151, "dfffff")]
    [InlineData(2_097_152, "e0200000")]
    [InlineData(268_435_455, "efffffff")]
    [InlineData(268_435_456, "f010000000")]
    [InlineData(34_359_738_367, "f7ffffffff")]
    [InlineData(34_359_738_368, "f80800000000")]
    [InlineData(4_398_046_511_103, "fbffffffffff")]
    [InlineData(4_398_046_511_104, "fc040000000000")]
    [InlineData(562_949_953_421_311, "fdffffffffffff")]
    [InlineData(562_949_953_421_312, "fe02000000000000")]
    [InlineData(72_057_594_037_927_935, "feffffffffffffff")]
    [InlineData(72_057_594_037_927_936, "ff0100000000000000")]
    [InlineData(ulong.MaxValue, "ffffffffffffffffff")]
    public void Writes_as_few_bytes_as_it_can(ulong value, string expected)
    {
        byte[] buffer = new byte[VariableInteger.MaxLength];

        int length = VariableInteger.Write(buffer, value);

        Assert.Equal(expected, Convert.ToHexStringLower(buffer.AsSpan(0, length)));
        Assert.Equal(length, VariableInteger.GetLength(value));
        Assert.True(VariableInteger.TryRead(buffer, out ulong read, out _));
        Assert.Equal(value, read);
    }

    [Theory]
    [InlineData("")]
    [InlineData("80")]
    [InlineData("ffffffffffffffff")]
    public void Reading_needs_every_byte(string encoded) =>
        Assert.False(VariableInteger.TryRead(Convert.FromHexString(encoded), out _, out _));
}
