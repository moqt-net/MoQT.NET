using System.Text;

namespace MoQT.NET.WebTransport;

/// <summary>Reads text in the Huffman code of HTTP, which gives common letters fewer bits.</summary>
/// <remarks>
/// RFC 7541, appendix B. "It is a canonical Huffman code": within a length, the codes count up in the order of the symbols, and the next length goes on from there.
/// So the lengths alone say what all codes are.
/// </remarks>
internal static class HuffmanCode
{
    private const int EndOfString = 256;
    private const int MaxLength = 30;

    private static readonly int[] s_counts = new int[MaxLength + 1]; // How many codes there are of each length.
    private static readonly int[] s_symbols = [.. Enumerable.Range(0, Lengths.Length).OrderBy(symbol => Lengths[symbol])]; // In the order of their codes.

    static HuffmanCode()
    {
        foreach (byte length in Lengths)
        {
            s_counts[length]++;
        }
    }

    /// <summary>How many bits each byte takes, and the end of the string as the last one.</summary>
    private static ReadOnlySpan<byte> Lengths =>
    [
        13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 28,
        6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6, 5, 5, 5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12, 10,
        13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6,
        15, 5, 6, 5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6, 6, 5, 6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28,
        20, 22, 20, 20, 22, 22, 22, 23, 22, 23, 23, 23, 23, 23, 24, 23, 24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24,
        22, 21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23, 21, 21, 22, 21, 23, 22, 23, 23, 20, 22, 22, 22, 23, 22, 22, 23,
        26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25, 19, 21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27,
        20, 24, 20, 21, 22, 21, 21, 23, 22, 22, 25, 25, 24, 24, 26, 23, 26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26,
        30,
    ];

    /// <summary>Returns null if it isn't valid.</summary>
    public static string? Decode(ReadOnlySpan<byte> bytes)
    {
        var text = new StringBuilder();
        (int code, int length, int first, int index) = (0, 0, 0, 0); // The first code of this length, and where its symbol is.
        for (int i = 0; i < bytes.Length * 8; i++)
        {
            code = (code << 1) | ((bytes[i / 8] >> (7 - (i % 8))) & 1);
            first = (first + s_counts[length]) << 1;
            index += s_counts[length++];
            if (code - first >= s_counts[length])
            {
                continue;
            }

            int symbol = s_symbols[index + code - first];
            if (symbol == EndOfString)
            {
                return null;
            }

            text.Append((char)symbol);
            (code, length, first, index) = (0, 0, 0, 0);
        }

        // Section 5.2, "String Literal Representation": what's left is padding, which is shorter than a byte and has only ones.
        return length < 8 && code == (1 << length) - 1 ? text.ToString() : null;
    }
}
