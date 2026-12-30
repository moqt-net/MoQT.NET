using System.Runtime.CompilerServices;
using MoQT.NET;
using MoQT.NET.Quic;
using MoQT.NET.WebTransport;

namespace Bench;

/// <summary>
/// Connects over WebTransport, like a browser does. The library only accepts such sessions, so this puts its client together from the library's own parts.
/// </summary>
internal static class WebTransportClient
{
    public static async Task<MoqtSession> ConnectAsync(int port, MoqtOptions options)
    {
        MoqtDraft draft = options.Drafts.Single();
        MoqtOptions http = new()
        {
            Drafts = [NameHttp()],
            TrustedCertificateFile = options.TrustedCertificateFile,
            CongestionControl = options.CongestionControl,
            StreamWindow = options.StreamWindow,
            MaxUnreadBytes = options.MaxUnreadBytes,
            MaxUnreadBytesPerStream = options.MaxUnreadBytesPerStream,
        };
        QuicConnection quic = await QuicConnection.ConnectAsync("localhost", (ushort)port, http, CancellationToken.None);
        var connection = new WebTransportConnection(quic, options, (_, _, _, _) => throw new InvalidOperationException("Servers don't ask."));
        await connection.PeerSettings;

        ITransportStream stream = await ((ITransportConnection)quic).OpenStreamAsync(bidirectional: true, priority: 1, CancellationToken.None);
        byte[] headers = HttpHeaders.Write(
            (":method", "CONNECT"),
            (":scheme", "https"),
            (":authority", $"localhost:{port}"),
            (":path", "/"),
            (":protocol", "webtransport"),
            ("wt-available-protocols", $"\"moqt-{draft.Number}\""));
        await stream.WriteAsync(HttpWriter.WriteFrame(HttpFrameType.Headers, headers), endStream: false);
        var reader = new HttpReader(stream.ReadAsync);
        var request = new HttpRequestStream(reader, (await reader.ReadFrameAsync())!.Value);
        string status = (await request.ReadHeadersAsync(options.MaxRequestHeadersSize))!.First(header => header.Name == ":status").Value;
        if (status != "200")
        {
            throw new MoqtException($"The server refused the session with the status {status}.");
        }

        connection.Start(stream, request, id: 0, draft); // The first stream that a client opens has this ID.
        return await MoqtSession.StartAsync(connection, isServer: false, new(), CancellationToken.None, options);
    }

    /// <summary>A draft with the name of HTTP/3, because the library's clients can only offer drafts.</summary>
    private static MoqtDraft22 NameHttp()
    {
        var draft = new MoqtDraft22();
        AlpnOf(draft) = GC.AllocateUninitializedArray<byte>(HttpConnection.Alpn.Length, pinned: true);
        HttpConnection.Alpn.CopyTo(AlpnOf(draft));
        return draft;
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_alpn")]
    private static extern ref byte[] AlpnOf(MoqtDraft draft);
}
