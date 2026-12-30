using System.Collections.Concurrent;
using MoQT.NET.Quic;

namespace MoQT.NET.WebTransport;

/// <summary>What HTTP/3 needs of a connection, besides the streams of a WebTransport session. RFC 9114, section 6, "Stream Mapping and Usage".</summary>
internal sealed class HttpConnection
{
    private readonly ITransportConnection _connection;
    private readonly int _maxFrameLength;
    private readonly Func<ITransportStream, HttpRequestStream, ulong, Task> _answer;
    private readonly ConcurrentDictionary<HttpStreamType, bool> _critical = new();
    private readonly TaskCompletionSource<IReadOnlyDictionary<HttpSetting, ulong>> _peerSettings = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private HttpException? _error;

    /// <param name="connection">The connection. Someone else accepts its streams, and gives each one to <see cref="ReadSessionIdAsync"/>.</param>
    /// <param name="maxFrameLength">How many bytes the settings or the headers of a request can have.</param>
    /// <param name="answer">Gets each request, with its stream and that one's ID.</param>
    public HttpConnection(ITransportConnection connection, int maxFrameLength, Func<ITransportStream, HttpRequestStream, ulong, Task> answer)
    {
        (_connection, _maxFrameLength, _answer) = (connection, maxFrameLength, answer);
        _ = RunAsync(SendSettingsAsync());
    }

    /// <summary>RFC 9114, section 3.1, "Discovering an HTTP/3 Endpoint": the name of the protocol while connecting. It stays at one address.</summary>
    public static ReadOnlySpan<byte> Alpn => "h3"u8;

    /// <summary>Completes when the other side's settings are there.</summary>
    public Task<IReadOnlyDictionary<HttpSetting, ulong>> PeerSettings => _peerSettings.Task;

    /// <summary>Which rule the other side broke, if that has ended the connection.</summary>
    public HttpException? Error => _error;

    /// <summary>Waits for something that reads from the other side. If that breaks a rule, the connection ends.</summary>
    public async Task RunAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (HttpException e)
        {
            Interlocked.CompareExchange(ref _error, e, null);
            await _connection.CloseAsync((ulong)e.Error).ConfigureAwait(false);
        }
        catch (QuicException)
        {
            // The stream has ended, or the connection has. Whoever accepts its streams notices that.
        }
    }

    public static void Refuse(ITransportStream stream, HttpError error)
    {
        stream.StopReading((ulong)error);
        if (stream.IsBidirectional)
        {
            stream.Reset((ulong)error);
        }
    }

    /// <summary>
    /// Reads the start of a stream that the other side opened. Returns the ID of the session that it belongs to,
    /// or null if it's one of HTTP/3 itself. This takes care of the rest of those.
    /// </summary>
    /// <param name="stream">The stream.</param>
    /// <param name="id">Its own ID, if it's bidirectional.</param>
    public async Task<ulong?> ReadSessionIdAsync(ITransportStream stream, ulong id)
    {
        var reader = new HttpReader(stream.ReadAsync);
        ulong? sessionId = stream.IsBidirectional
            ? await ReadBidirectionalAsync(stream, reader, id).ConfigureAwait(false)
            : await ReadUnidirectionalAsync(stream, reader).ConfigureAwait(false);

        // It's the ID of the stream of a request. RFC 9000, section 2.1: those are multiples of 4.
        return sessionId is null || sessionId % 4 == 0 ? sessionId : throw new HttpException(HttpError.IdError, $"No session can have the ID {sessionId}.");
    }

    private async Task SendSettingsAsync()
    {
        ITransportStream control = await _connection.OpenStreamAsync(bidirectional: false, priority: ushort.MaxValue, CancellationToken.None).ConfigureAwait(false);
        byte[] settings = HttpWriter.WriteSettings(
            (HttpSetting.MaxFieldSectionSize, (ulong)_maxFrameLength),
            (HttpSetting.EnableConnectProtocol, 1ul),
            (HttpSetting.Datagram, 1ul),
            (HttpSetting.WebTransport02, 1ul),
            (HttpSetting.WebTransport07, 1ul));
        await control.WriteAsync((byte[])[(byte)HttpStreamType.Control, .. settings], endStream: false).ConfigureAwait(false);
    }

    /// <summary>Returns the ID of the session that the stream belongs to, or null if it's a request.</summary>
    private async Task<ulong?> ReadBidirectionalAsync(ITransportStream stream, HttpReader reader, ulong id)
    {
        if (await reader.ReadFrameAsync(startsStream: true).ConfigureAwait(false) is not { } first)
        {
            return null;
        }

        if (first.Type == HttpFrameType.WebTransportStream)
        {
            return first.Length;
        }

        _ = RunAsync(_answer(stream, new HttpRequestStream(reader, first), id));
        return null;
    }

    /// <summary>Returns the ID of the session that the stream belongs to, or null if it's for something else.</summary>
    private async Task<ulong?> ReadUnidirectionalAsync(ITransportStream stream, HttpReader reader)
    {
        switch ((HttpStreamType?)await reader.ReadNumberAsync().ConfigureAwait(false))
        {
            case null:
                break;
            case HttpStreamType.WebTransport:
                return await reader.ReadNumberAsync().ConfigureAwait(false);
            case var type and (HttpStreamType.Control or HttpStreamType.QpackEncoder or HttpStreamType.QpackDecoder):
                if (!_critical.TryAdd(type.Value, true))
                {
                    throw new HttpException(HttpError.StreamCreationError, $"There are two streams of the type {type}.");
                }

                _ = RunAsync(ReadCriticalAsync(stream, reader, type.Value));
                break;
            default:
                Refuse(stream, HttpError.StreamCreationError); // RFC 9114, section 6.2: which isn't an error of the connection.
                break;
        }

        return null;
    }

    /// <summary>Reads one of the streams that have to stay open for as long as the connection.</summary>
    private async Task ReadCriticalAsync(ITransportStream stream, HttpReader reader, HttpStreamType type)
    {
        try
        {
            if (type == HttpStreamType.Control)
            {
                _peerSettings.TrySetResult(await HttpControlStream.ReadSettingsAsync(reader, _maxFrameLength).ConfigureAwait(false));
                await HttpControlStream.ReadRestAsync(reader).ConfigureAwait(false);
            }

            byte[] ignored = new byte[256];
            while (await stream.ReadAsync(ignored).ConfigureAwait(false) > 0)
            {
                // Nothing in it matters here.
            }
        }
        catch (QuicException e) when (e is { ErrorCode: not null, IsConnectionLost: false })
        {
            // The other side has reset it.
        }

        throw new HttpException(HttpError.ClosedCriticalStream, $"The other side ended the stream {type}.");
    }
}
