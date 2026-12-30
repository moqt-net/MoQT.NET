namespace MoQT.NET.WebTransport;

/// <summary>Reads numbers and frames. It never takes more bytes than it needs, because the rest of a stream can belong to someone else.</summary>
/// <param name="read">Waits for bytes, and returns 0 at the end.</param>
internal sealed class HttpReader(Func<Memory<byte>, ValueTask<int>> read)
{
    private readonly byte[] _number = new byte[HttpNumber.MaxLength];
    private byte[]? _skipped;

    /// <summary>Returns null at the end.</summary>
    public async ValueTask<ulong?> ReadNumberAsync()
    {
        if (await read(_number.AsMemory(0, 1)).ConfigureAwait(false) == 0)
        {
            return null;
        }

        int length = HttpNumber.GetLength(_number[0]);
        await FillAsync(_number.AsMemory(1, length - 1)).ConfigureAwait(false);
        return HttpNumber.Read(_number.AsSpan(0, length));
    }

    /// <summary>Reads the start of the next frame or capsule, which look the same. Returns null at the end.</summary>
    public async ValueTask<(ulong Type, ulong Length)?> ReadStartAsync() =>
        await ReadNumberAsync().ConfigureAwait(false) is { } type ? (type, await ReadNumberAsync().ConfigureAwait(false) ?? throw EndedEarly()) : null;

    /// <summary>Reads the start of the next frame. Returns null at the end.</summary>
    /// <param name="startsStream">
    /// Whether the other side opened a bidirectional stream with it. Then it can also have <see cref="HttpFrameType.WebTransportStream"/>, and the ID of a session as its length.
    /// </param>
    public async ValueTask<(HttpFrameType Type, ulong Length)?> ReadFrameAsync(bool startsStream = false)
    {
        if (await ReadStartAsync().ConfigureAwait(false) is not var (type, length))
        {
            return null;
        }

        if (type is 0x2 or 0x6 or 0x8 or 0x9 or (ulong)HttpFrameType.PushPromise) // Section 7.2.8 keeps the first four for HTTP/2. The last one is for pushes, which nobody allows here.
        {
            throw new HttpException(HttpError.FrameUnexpected, $"A frame has the type 0x{type:x}.");
        }

        if (type == (ulong)HttpFrameType.WebTransportStream && !startsStream)
        {
            throw new HttpException(HttpError.FrameError, "A WebTransport stream starts in the middle of another stream.");
        }

        return ((HttpFrameType)type, length);
    }

    /// <summary>Reads the rest of a frame.</summary>
    /// <param name="length">How long it is.</param>
    /// <param name="maxLength">How long it can be.</param>
    public async ValueTask<byte[]> ReadBytesAsync(ulong length, int maxLength)
    {
        if (length > (ulong)maxLength)
        {
            throw new HttpException(HttpError.ExcessiveLoad, $"A frame has more than {maxLength} bytes.");
        }

        byte[] bytes = new byte[length];
        await FillAsync(bytes).ConfigureAwait(false);
        return bytes;
    }

    public async ValueTask SkipAsync(ulong count)
    {
        while (count > 0)
        {
            _skipped ??= new byte[1024];
            int length = await read(_skipped.AsMemory(0, (int)Math.Min(count, (ulong)_skipped.Length))).ConfigureAwait(false);
            count -= length > 0 ? (ulong)length : throw EndedEarly();
        }
    }

    /// <summary>Reads as many bytes as fit.</summary>
    public async ValueTask FillAsync(Memory<byte> bytes)
    {
        while (!bytes.IsEmpty)
        {
            int length = await read(bytes).ConfigureAwait(false);
            bytes = length > 0 ? bytes[length..] : throw EndedEarly();
        }
    }

    // RFC 9114, section 7.1, "Frame Layout"
    private static HttpException EndedEarly() => new(HttpError.FrameError, "A stream ends in the middle of a frame.");
}
