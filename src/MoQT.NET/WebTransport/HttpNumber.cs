using System.Buffers.Binary;

namespace MoQT.NET.WebTransport;

/// <summary>
/// RFC 9000, section 16, "Variable-Length Integer Encoding", which isn't the one of MoQT. The first two bits say whether a number has 1, 2, 4 or 8 bytes.
/// </summary>
internal static class HttpNumber
{
    public const int MaxLength = 8;

    public static int GetLength(byte first) => 1 << (first >> 6);

    /// <summary>Reads a number from exactly as many bytes as it has.</summary>
    public static ulong Read(ReadOnlySpan<byte> bytes) => bytes.Length switch
    {
        1 => bytes[0],
        2 => BinaryPrimitives.ReadUInt16BigEndian(bytes) & 0x3fffu,
        4 => BinaryPrimitives.ReadUInt32BigEndian(bytes) & 0x3fff_ffffu,
        _ => BinaryPrimitives.ReadUInt64BigEndian(bytes) & 0x3fff_ffff_ffff_ffff,
    };

    /// <summary>Writes a number in as few bytes as it can, and returns how many.</summary>
    public static int Write(Span<byte> destination, ulong value)
    {
        switch (value)
        {
            case < 1 << 6:
                destination[0] = (byte)value;
                return 1;
            case < 1 << 14:
                BinaryPrimitives.WriteUInt16BigEndian(destination, (ushort)(value | 0x4000));
                return 2;
            case < 1 << 30:
                BinaryPrimitives.WriteUInt32BigEndian(destination, (uint)value | 0x8000_0000);
                return 4;
            default:
                BinaryPrimitives.WriteUInt64BigEndian(destination, value | 0xc000_0000_0000_0000);
                return 8;
        }
    }
}
