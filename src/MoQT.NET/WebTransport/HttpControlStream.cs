namespace MoQT.NET.WebTransport;

/// <summary>What the other side says about the whole connection. RFC 9114, section 6.2.1, "Control Streams".</summary>
internal static class HttpControlStream
{
    /// <summary>Reads the settings, which come first.</summary>
    /// <param name="reader">The stream, after its type.</param>
    /// <param name="maxLength">How many bytes they can have.</param>
    public static async Task<IReadOnlyDictionary<HttpSetting, ulong>> ReadSettingsAsync(HttpReader reader, int maxLength)
    {
        if (await reader.ReadFrameAsync().ConfigureAwait(false) is not (HttpFrameType.Settings, var length))
        {
            throw new HttpException(HttpError.MissingSettings, "The control stream doesn't start with the settings.");
        }

        return ReadSettings(await reader.ReadBytesAsync(length, maxLength).ConfigureAwait(false));
    }

    /// <summary>Reads on for as long as the connection lasts. Nothing else on this stream matters here, but it can't end.</summary>
    public static async Task ReadRestAsync(HttpReader reader)
    {
        while (await reader.ReadFrameAsync().ConfigureAwait(false) is var (type, length))
        {
            switch (type)
            {
                case HttpFrameType.Data or HttpFrameType.Headers or HttpFrameType.Settings:
                    throw new HttpException(HttpError.FrameUnexpected, $"The control stream has a frame of the type {type}.");
                case HttpFrameType.CancelPush:
                    throw new HttpException(HttpError.IdError, "The other side cancels something that was never pushed.");
                default:
                    await reader.SkipAsync(length).ConfigureAwait(false);
                    break;
            }
        }

        throw new HttpException(HttpError.ClosedCriticalStream, "The other side ended its control stream.");
    }

    private static Dictionary<HttpSetting, ulong> ReadSettings(ReadOnlySpan<byte> bytes)
    {
        var settings = new Dictionary<HttpSetting, ulong>();
        while (!bytes.IsEmpty)
        {
            ulong setting = ReadNumber(ref bytes);
            ulong value = ReadNumber(ref bytes);

            // Section 7.2.4.1: these belong to HTTP/2.
            if (setting is >= 0x2 and <= 0x5 || !settings.TryAdd((HttpSetting)setting, value))
            {
                throw new HttpException(HttpError.SettingsError, $"The setting 0x{setting:x} can't be there, or not twice.");
            }
        }

        return settings;
    }

    private static ulong ReadNumber(ref ReadOnlySpan<byte> bytes)
    {
        int length = bytes.IsEmpty ? 1 : HttpNumber.GetLength(bytes[0]);
        if (length > bytes.Length)
        {
            throw new HttpException(HttpError.FrameError, "The settings end in the middle of a number.");
        }

        ulong number = HttpNumber.Read(bytes[..length]);
        bytes = bytes[length..];
        return number;
    }
}
