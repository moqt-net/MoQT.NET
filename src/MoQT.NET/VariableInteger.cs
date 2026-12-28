namespace MoQT.NET;

/// <summary>
/// Drafts 18 and 22, section "Variable-Length Integers". The leading 1 bits of the first byte say how many bytes follow.
/// </summary>
internal static class VariableInteger
{
    public const int MaxLength = 9;

    /// <summary>The fewest bytes that hold the value: 7 bits in each, except that the ninth byte makes room for all 64.</summary>
    public static int GetLength(ulong value) => Math.Min((70 - (int)ulong.LeadingZeroCount(value | 1)) / 7, MaxLength);

    /// <summary>Writes the value in as few bytes as it can, and returns how many.</summary>
    public static int Write(Span<byte> destination, ulong value)
    {
        int length = GetLength(value);
        for (int i = length - 1; i > 0; i--)
        {
            destination[i] = (byte)value;
            value >>= 8;
        }

        destination[0] = (byte)(~(0xFF >> (length - 1)) | (int)value);
        return length;
    }

    /// <summary>Reads a value of any length. Returns false if some of its bytes are missing.</summary>
    public static bool TryRead(ReadOnlySpan<byte> source, out ulong value, out int length)
    {
        length = source.IsEmpty ? 1 : byte.LeadingZeroCount((byte)~source[0]) + 1;
        value = 0;
        if (source.Length < length)
        {
            return false;
        }

        value = (ulong)(source[0] & (0xFF >> length));
        foreach (byte next in source[1..length])
        {
            value = (value << 8) | next;
        }

        return true;
    }
}
