using System.Text;

namespace MoQT.NET.WebTransport;

/// <summary>Reads and writes the headers of a request or an answer.</summary>
/// <remarks>
/// RFC 9204, "QPACK". A sender can refer to headers that were sent before, but only as far as the settings of the other side allow it.
/// Ours don't, so there are only references to a fixed table of common headers.
/// </remarks>
internal static class HttpHeaders
{
    // RFC 9204, appendix A, "Static Table": 24 to 28 and 63 to 71.
    private static readonly string[] s_statuses = ["103", "200", "304", "404", "503", "100", "204", "206", "302", "400", "403", "421", "425", "500"];

    /// <summary>Reads all headers in their order. Common ones that WebTransport has no use for are left out.</summary>
    /// <exception cref="HttpException">They can't be read.</exception>
    public static List<(string Name, string Value)> Read(ReadOnlySpan<byte> bytes)
    {
        var headers = new List<(string, string)>();
        bool refersToOthers = ReadNumber(ref bytes, prefix: 8) != 0; // Section 4.5.1, "Encoded Field Section Prefix"
        bool isNegative = !bytes.IsEmpty && bytes[0] >= 0x80;
        ReadNumber(ref bytes, prefix: 7);
        if (refersToOthers || isNegative)
        {
            throw Unreadable();
        }

        while (!bytes.IsEmpty)
        {
            (string name, string value) = bytes[0] switch
            {
                // Section 4.5.2, "Indexed Field Line"
                >= 0xc0 => GetCommon(ReadNumber(ref bytes, prefix: 6)),

                // Section 4.5.4, "Literal Field Line with Name Reference". The bit 0x20 is for those who pass it on.
                (>= 0x50 and < 0x60) or (>= 0x70 and < 0x80) => (GetCommon(ReadNumber(ref bytes, prefix: 4)).Name, ReadText(ref bytes, prefix: 7)),

                // Section 4.5.6, "Literal Field Line with Literal Name"
                >= 0x20 and < 0x40 => (ReadText(ref bytes, prefix: 3), ReadText(ref bytes, prefix: 7)),

                // The others refer to headers that were sent before.
                _ => throw Unreadable(),
            };
            if (name.Length > 0)
            {
                headers.Add((name, value));
            }
        }

        return headers;
    }

    /// <summary>Writes headers as they are, without saving any bytes.</summary>
    public static byte[] Write(params ReadOnlySpan<(string Name, string Value)> headers)
    {
        var bytes = new List<byte> { 0, 0 };
        foreach ((string name, string value) in headers)
        {
            WriteText(0x20, prefix: 3, name);
            WriteText(0, prefix: 7, value);
        }

        return [.. bytes];

        // RFC 7541, section 5.1, "Integer Representation"
        void WriteText(int start, int prefix, string text)
        {
            int max = (1 << prefix) - 1;
            bytes.Add((byte)(start | Math.Min(text.Length, max)));
            if (text.Length >= max)
            {
                int rest = text.Length - max;
                for (; rest >= 0x80; rest >>= 7)
                {
                    bytes.Add((byte)(rest | 0x80));
                }

                bytes.Add((byte)rest);
            }

            bytes.AddRange(Encoding.Latin1.GetBytes(text));
        }
    }

    // RFC 9204, appendix A, "Static Table". It has 99 headers.
    private static (string Name, string Value) GetCommon(ulong index) => index switch
    {
        0 => (":authority", ""),
        1 => (":path", "/"),
        15 => (":method", "CONNECT"),
        >= 16 and <= 21 => (":method", "another"),
        22 => (":scheme", "http"),
        23 => (":scheme", "https"),
        >= 24 and <= 28 => (":status", s_statuses[(int)index - 24]),
        >= 63 and <= 71 => (":status", s_statuses[(int)index - 58]),
        90 => ("origin", ""),
        < 99 => ("", ""),
        _ => throw Unreadable(),
    };

    private static ulong ReadNumber(ref ReadOnlySpan<byte> bytes, int prefix)
    {
        ulong max = (1ul << prefix) - 1;
        ulong number = ReadByte(ref bytes) & max;
        if (number < max)
        {
            return number;
        }

        for (int shift = 0; shift < 63; shift += 7) // Section 4.1.1, "Prefixed Integers", asks for 62 bits.
        {
            byte next = ReadByte(ref bytes);
            number += (next & 0x7ful) << shift;
            if (next < 0x80)
            {
                return number;
            }
        }

        throw Unreadable();
    }

    /// <summary>Reads text whose length has so many bits in the first byte. The bit before those says whether it's in the Huffman code.</summary>
    private static string ReadText(ref ReadOnlySpan<byte> bytes, int prefix)
    {
        bool isHuffman = !bytes.IsEmpty && ((bytes[0] >> prefix) & 1) != 0;
        ulong length = ReadNumber(ref bytes, prefix);
        if (length > (ulong)bytes.Length)
        {
            throw Unreadable();
        }

        ReadOnlySpan<byte> text = bytes[..(int)length];
        bytes = bytes[(int)length..];
        return isHuffman ? HuffmanCode.Decode(text) ?? throw Unreadable() : Encoding.Latin1.GetString(text);
    }

    private static byte ReadByte(ref ReadOnlySpan<byte> bytes)
    {
        if (bytes.IsEmpty)
        {
            throw Unreadable();
        }

        byte first = bytes[0];
        bytes = bytes[1..];
        return first;
    }

    private static HttpException Unreadable() => new(HttpError.QpackDecompressionFailed, "The headers can't be read.");
}
