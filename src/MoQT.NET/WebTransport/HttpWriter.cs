using System.Buffers.Binary;
using System.Text.Unicode;

namespace MoQT.NET.WebTransport;

/// <summary>Writes whole frames.</summary>
internal static class HttpWriter
{
    /// <summary>The WebTransport drafts, section "Session Termination": a capsule that ends a session with a code and a reason.</summary>
    public const ulong CloseSession = 0x2843;

    /// <summary>The same section: how many bytes a reason can have.</summary>
    public const int MaxReasonLength = 1024;

    public static byte[] WriteFrame(HttpFrameType type, ReadOnlySpan<byte> body) => Write((ulong)type, body);

    public static byte[] WriteSettings(params ReadOnlySpan<(HttpSetting Setting, ulong Value)> settings)
    {
        Span<byte> body = new byte[settings.Length * 2 * HttpNumber.MaxLength];
        int length = 0;
        foreach ((HttpSetting setting, ulong value) in settings)
        {
            length += HttpNumber.Write(body[length..], (ulong)setting);
            length += HttpNumber.Write(body[length..], value);
        }

        return WriteFrame(HttpFrameType.Settings, body[..length]);
    }

    /// <summary>Writes as much of the reason as can be sent.</summary>
    public static byte[] WriteClose(uint code, string reason)
    {
        Span<byte> body = stackalloc byte[sizeof(uint) + MaxReasonLength];
        BinaryPrimitives.WriteUInt32BigEndian(body, code);
        Utf8.FromUtf16(reason, body[sizeof(uint)..], out _, out int length);
        return WriteFrame(HttpFrameType.Data, Write(CloseSession, body[..(sizeof(uint) + length)]));
    }

    // Frames and capsules look the same.
    private static byte[] Write(ulong type, ReadOnlySpan<byte> body)
    {
        Span<byte> start = stackalloc byte[2 * HttpNumber.MaxLength];
        int length = HttpNumber.Write(start, type);
        length += HttpNumber.Write(start[length..], (ulong)body.Length);
        return [.. start[..length], .. body];
    }
}
