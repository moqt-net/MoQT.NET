using System.Runtime.CompilerServices;
using MoQT.NET.Quic;

namespace MoQT.NET.WebTransport;

/// <summary>
/// A stream of a session. The WebTransport drafts, sections "Unidirectional Streams" and "Bidirectional Streams": the first bytes say that it's one,
/// and which session it belongs to.
/// </summary>
/// <param name="stream">The stream of the connection.</param>
/// <param name="translate">Says what an error of the connection means to the session.</param>
/// <param name="header">Those first bytes, if this side opened the stream. They go out with the first ones that are written.</param>
/// <param name="belongs">If the other side opened it: completes once those bytes are read, with whether the stream belongs to the session.</param>
internal sealed class WebTransportStream(
    ITransportStream stream, Func<QuicException, QuicException> translate, byte[]? header = null, Task<bool>? belongs = null) : ITransportStream
{
    private byte[]? _header = header;
    private Task<bool>? _belongs = belongs;

    public bool IsBidirectional => stream.IsBidirectional;

    public Task WritingEnded => stream.WritingEnded;

    public Task ReadingEnded => stream.ReadingEnded;

    /// <summary>Fails if the stream isn't one of the session.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<int> ReadAsync(Memory<byte> buffer)
    {
        if (_belongs is { } belongs)
        {
            if (!await belongs.ConfigureAwait(false))
            {
                throw new QuicException("The stream isn't part of the session.");
            }

            _belongs = null;
        }

        try
        {
            return await stream.ReadAsync(buffer).ConfigureAwait(false);
        }
        catch (QuicException e)
        {
            throw translate(e);
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream, ReadOnlyMemory<byte> more = default)
    {
        if (_header is { } header)
        {
            bytes = (byte[])[.. header, .. bytes.Span];
            _header = null;
        }

        try
        {
            await stream.WriteAsync(bytes, endStream, more).ConfigureAwait(false);
        }
        catch (QuicException e)
        {
            throw translate(e);
        }
    }

    public void Reset(ulong errorCode)
    {
        if (IsOurs)
        {
            stream.Reset(WebTransportError.ToHttp(errorCode));
        }
    }

    public void StopReading(ulong errorCode)
    {
        if (IsOurs)
        {
            stream.StopReading(WebTransportError.ToHttp(errorCode));
        }
    }

    /// <summary>The session can give up on a stream before it reads anything. If that has turned out to be one of HTTP/3 itself, it has to go on.</summary>
    private bool IsOurs => _belongs is not { IsCompletedSuccessfully: true, Result: false };
}
