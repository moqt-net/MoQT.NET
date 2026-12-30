using System.Text;

namespace MoQT.NET.WebTransport;

/// <summary>Waits for a client's request for a session, and answers it. The WebTransport drafts, section "Creating a New Session".</summary>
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
        try
        {
            if (await Task.WhenAny(started.Task, connection.Closed).WaitAsync(cancellationToken).ConfigureAwait(false) != started.Task)
            {
                throw await connection.Closed.ConfigureAwait(false);
            }

            await started.Task.ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.CloseAsync(errorCode: 0).ConfigureAwait(false);
            throw;
        }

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

    /// <summary>Text of a client can be long, and this can get into a log.</summary>
    public static string Shorten(string text) => text.Length <= 200 ? text : text[..200] + "...";

    private static string NameOf(MoqtDraft draft) => $"\"{Encoding.ASCII.GetString(draft.Alpn)}\"";

    private static ValueTask WriteAsync(ITransportStream stream, bool endStream, params ReadOnlySpan<(string, string)> headers) =>
        stream.WriteAsync(HttpWriter.WriteFrame(HttpFrameType.Headers, HttpHeaders.Write(headers)), endStream);
}
