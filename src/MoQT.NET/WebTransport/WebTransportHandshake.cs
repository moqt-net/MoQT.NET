using System.Text;

namespace MoQT.NET.WebTransport;

/// <summary>Asks a server for a session, or answers a client that does. The WebTransport drafts, section "Creating a New Session".</summary>
internal static class WebTransportHandshake
{
    /// <summary>Accepts one session, and answers any other requests. If that fails, the connection ends.</summary>
    /// <param name="transport">The connection. Nobody else can accept its streams.</param>
    /// <param name="options">The drafts to accept, and the limits of the session.</param>
    /// <param name="isOriginAllowed">Whether the pages of an origin can connect.</param>
    /// <param name="cancellationToken">Stops waiting.</param>
    public static async Task<WebTransportConnection> AcceptAsync(
        ITransportConnection transport, MoqtOptions options, Func<string, bool> isOriginAllowed, CancellationToken cancellationToken)
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bool isAsked = false;
        var connection = new WebTransportConnection(transport, options, AnswerAsync);
        await WaitForStartAsync(transport, connection, started.Task, cancellationToken).ConfigureAwait(false);
        return connection;

        async Task AnswerAsync(WebTransportConnection connection, ITransportStream stream, HttpRequestStream request, ulong id)
        {
            if (await request.ReadHeadersAsync(options.MaxRequestHeadersSize).ConfigureAwait(false) is not { } headers)
            {
                return;
            }

            if (WebTransportRequest.Read(headers) is not { } wanted)
            {
                await RefuseAsync(stream, "404").ConfigureAwait(false);
            }
            else if (Interlocked.Exchange(ref isAsked, true))
            {
                HttpConnection.Refuse(stream, HttpError.RequestRejected);
            }
            else
            {
                try
                {
                    await StartAsync(connection, stream, request, id, wanted).ConfigureAwait(false);
                    started.SetResult();
                }
                catch (Exception e)
                {
                    started.SetException(e);
                }
            }
        }

        async Task StartAsync(WebTransportConnection connection, ITransportStream stream, HttpRequestStream request, ulong id, WebTransportRequest wanted)
        {
            IReadOnlyDictionary<HttpSetting, ulong> settings = await connection.PeerSettings.ConfigureAwait(false);
            if (wanted.Origin is { } origin && !isOriginAllowed(origin))
            {
                await RefuseAsync(stream, "403").ConfigureAwait(false);
                throw new OriginRefusedException(origin);
            }

            if (settings.GetValueOrDefault(HttpSetting.Datagram) != 1)
            {
                await RefuseAsync(stream, "400").ConfigureAwait(false);
                throw new MoqtException("The client doesn't take datagrams.");
            }

            MoqtDraft? draft = options.Drafts.OrderByDescending(draft => draft.Number).FirstOrDefault(draft => wanted.Protocols.Contains(NameOf(draft)));
            if (draft is null)
            {
                await RefuseAsync(stream, "400").ConfigureAwait(false);
                throw new MoqtException($"The client offers no draft that is known here: {Shorten(string.Join(", ", wanted.Protocols))}");
            }

            // These are the names that browsers look for. Only the drafts after 12 have the second one, but they all send and take it.
            await WriteAsync(stream, endStream: false, (":status", "200"), ("sec-webtransport-http3-draft", "draft02"), ("wt-protocol", NameOf(draft))).ConfigureAwait(false);
            connection.Start(stream, request, id, draft, wanted);
        }

        // Waits until the client has the answer, because the connection can end after that.
        async Task RefuseAsync(ITransportStream stream, string status)
        {
            await WriteAsync(stream, endStream: true, (":status", status)).ConfigureAwait(false);
            stream.StopReading((ulong)HttpError.NoError); // RFC 9114, section 4.1: the client still takes the answer. Without this, the stream stays open.
            await stream.WritingEnded.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>Asks for a session. If that fails, the connection ends.</summary>
    /// <param name="transport">The connection. Nobody else can use it.</param>
    /// <param name="address">The server's authority and path.</param>
    /// <param name="options">The drafts to offer, and the limits of the session.</param>
    /// <param name="cancellationToken">Gives up on the session.</param>
    public static async Task<WebTransportConnection> ConnectAsync(
        ITransportConnection transport, SetupMessage address, MoqtOptions options, CancellationToken cancellationToken)
    {
        // RFC 9114, section 6.1, "Bidirectional Streams"
        var connection = new WebTransportConnection(
            transport, options, (_, _, _, _) => throw new HttpException(HttpError.StreamCreationError, "The server sent a request, which only clients can."));
        await WaitForStartAsync(transport, connection, AskAsync(), cancellationToken).ConfigureAwait(false);
        return connection;

        async Task AskAsync()
        {
            IReadOnlyDictionary<HttpSetting, ulong> settings = await connection.PeerSettings.ConfigureAwait(false);
            bool hasWebTransport = settings.GetValueOrDefault(HttpSetting.WebTransport02) == 1 || settings.GetValueOrDefault(HttpSetting.WebTransport07) > 0;
            if (!hasWebTransport || settings.GetValueOrDefault(HttpSetting.Datagram) != 1)
            {
                throw new MoqtException("The server doesn't take WebTransport, or not the drafts 02 to 12 of it.");
            }

            ITransportStream stream = await transport.OpenStreamAsync(bidirectional: true, priority: ushort.MaxValue, cancellationToken).ConfigureAwait(false);
            IEnumerable<string> drafts = options.Drafts.OrderByDescending(draft => draft.Number).Select(NameOf);
            await WriteAsync(
                stream,
                endStream: false,
                (":method", "CONNECT"),
                (":scheme", "https"),
                (":authority", address.Authority!),
                (":path", address.Path!),
                (":protocol", "webtransport"),
                ("sec-webtransport-http3-draft02", "1"),
                ("wt-available-protocols", string.Join(", ", drafts))).ConfigureAwait(false);
            var request = new HttpRequestStream(new(stream.ReadAsync));
            ILookup<string, string> answer = await ReadAnswerAsync(request).ConfigureAwait(false);
            string? chosen = answer["wt-protocol"].FirstOrDefault()?.Split(';')[0].Trim();
            MoqtDraft draft = options.Drafts.FirstOrDefault(draft => NameOf(draft) == chosen)
                ?? throw new MoqtException("The server took the session without choosing one of the drafts that were offered.");
            connection.Start(stream, request, id: 0, draft); // RFC 9000, section 2.1: the ID of the first stream that a client opens.
        }

        async Task<ILookup<string, string>> ReadAnswerAsync(HttpRequestStream request)
        {
            while (await request.ReadHeadersAsync(options.MaxRequestHeadersSize).ConfigureAwait(false) is { } headers)
            {
                ILookup<string, string> answer = headers.ToLookup(header => header.Name, header => header.Value);
                string[] statuses = [.. answer[":status"]];
                if (statuses is not [{ Length: 3 } status] || status.AsSpan().ContainsAnyExceptInRange('0', '9'))
                {
                    throw new HttpException(HttpError.MessageError, "The server sent a malformed answer.");
                }

                switch (status[0])
                {
                    case '1': // RFC 9114, section 4.1: any number of these can come before the answer.
                        break;
                    case '2':
                        return answer;
                    default:
                        throw new MoqtException($"The server refused the session with the HTTP status {status}.");
                }
            }

            throw new MoqtException("The server ended the request without an answer.");
        }
    }

    /// <summary>Text of a client can be long, and this can get into a log.</summary>
    public static string Shorten(string text) => text.Length <= 200 ? text : text[..200] + "...";

    /// <summary>Waits until a session has started. If that fails, the connection ends.</summary>
    private static async Task WaitForStartAsync(
        ITransportConnection transport, WebTransportConnection connection, Task starting, CancellationToken cancellationToken)
    {
        try
        {
            if (await Task.WhenAny(starting, connection.Closed).WaitAsync(cancellationToken).ConfigureAwait(false) != starting)
            {
                throw await connection.Closed.ConfigureAwait(false);
            }

            await starting.ConfigureAwait(false);
        }
        catch (Exception e)
        {
            if (e is HttpException broken)
            {
                await transport.CloseAsync((ulong)broken.Error).ConfigureAwait(false);
            }

            await connection.CloseAsync(errorCode: 0).ConfigureAwait(false);
            throw;
        }
    }

    private static string NameOf(MoqtDraft draft) => $"\"{Encoding.ASCII.GetString(draft.Alpn)}\"";

    private static ValueTask WriteAsync(ITransportStream stream, bool endStream, params ReadOnlySpan<(string, string)> headers) =>
        stream.WriteAsync(HttpWriter.WriteFrame(HttpFrameType.Headers, HttpHeaders.Write(headers)), endStream);
}
