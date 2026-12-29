namespace MoQT.NET.WebTransport;

/// <summary>Writes whole frames.</summary>
internal static class HttpWriter
{
    public static byte[] WriteFrame(HttpFrameType type, ReadOnlySpan<byte> body)
    {
        Span<byte> start = stackalloc byte[2 * HttpNumber.MaxLength];
        int length = HttpNumber.Write(start, (ulong)type);
        length += HttpNumber.Write(start[length..], (ulong)body.Length);
        return [.. start[..length], .. body];
    }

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
}
