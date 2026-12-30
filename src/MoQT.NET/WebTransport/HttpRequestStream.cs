using System.Buffers.Binary;
using System.Text;

namespace MoQT.NET.WebTransport;

/// <summary>The stream of a request for a WebTransport session. It stays open for as long as the session.</summary>
internal sealed class HttpRequestStream
{
    private readonly HttpReader _frames;
    private readonly HttpReader _capsules;
    private (HttpFrameType Type, ulong Length)? _first;
    private ulong _dataLeft;

    /// <param name="frames">The stream, after the start of its first frame if someone has read that.</param>
    /// <param name="first">That start.</param>
    public HttpRequestStream(HttpReader frames, (HttpFrameType Type, ulong Length)? first = null)
    {
        (_frames, _first) = (frames, first);
        _capsules = new(ReadDataAsync);
    }

    /// <summary>Reads the headers. Returns null if the stream ends without them.</summary>
    public async Task<List<(string Name, string Value)>?> ReadHeadersAsync(int maxLength) =>
        await FindFrameAsync(HttpFrameType.Headers).ConfigureAwait(false) is { } length
            ? HttpHeaders.Read(await _frames.ReadBytesAsync(length, maxLength).ConfigureAwait(false))
            : null;

    /// <summary>Waits until the other side ends the session, and returns its code and reason, or null if it gives none.</summary>
    /// <remarks>The WebTransport drafts, section "Session Termination". RFC 9297, section 3.2: other capsules are skipped.</remarks>
    public async Task<(uint Code, string Reason)?> ReadCloseAsync()
    {
        while (await _capsules.ReadStartAsync().ConfigureAwait(false) is var (type, length))
        {
            if (type != HttpWriter.CloseSession)
            {
                await _capsules.SkipAsync(length).ConfigureAwait(false);
                continue;
            }

            if (length < sizeof(uint))
            {
                throw new HttpException(HttpError.MessageError, "The end of a session has no code.");
            }

            byte[] body = await _capsules.ReadBytesAsync(length, sizeof(uint) + HttpWriter.MaxReasonLength).ConfigureAwait(false);
            return (BinaryPrimitives.ReadUInt32BigEndian(body), Encoding.UTF8.GetString(body.AsSpan(sizeof(uint))));
        }

        return null;
    }

    /// <summary>Capsules can be split over any number of frames.</summary>
    private async ValueTask<int> ReadDataAsync(Memory<byte> buffer)
    {
        while (_dataLeft == 0)
        {
            if (await FindFrameAsync(HttpFrameType.Data).ConfigureAwait(false) is not { } length)
            {
                return 0;
            }

            _dataLeft = length;
        }

        int count = (int)Math.Min((ulong)buffer.Length, _dataLeft);
        await _frames.FillAsync(buffer[..count]).ConfigureAwait(false);
        _dataLeft -= (ulong)count;
        return count;
    }

    /// <summary>Finds the next frame, which has to be of this type, apart from those that aren't known here. Returns its length, or null at the end.</summary>
    private async ValueTask<ulong?> FindFrameAsync(HttpFrameType wanted)
    {
        while ((_first ?? await _frames.ReadFrameAsync().ConfigureAwait(false)) is var (type, length))
        {
            _first = null;
            if (type == wanted)
            {
                return length;
            }

            if (Enum.IsDefined(type))
            {
                throw new HttpException(HttpError.FrameUnexpected, $"A request has a frame of the type {type}, where only {wanted} fits.");
            }

            await _frames.SkipAsync(length).ConfigureAwait(false);
        }

        return null;
    }
}
