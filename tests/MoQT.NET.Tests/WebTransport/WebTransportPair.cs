using MoQT.NET.WebTransport;

namespace MoQT.NET.Tests.WebTransport;

/// <summary>Starts a session between two sides, without the checks that a server makes.</summary>
internal static class WebTransportPair
{
    public static async Task<(WebTransportConnection Client, WebTransportConnection Server)> ConnectAsync(ITransportConnection client, ITransportConnection server, MoqtOptions? options = null)
    {
        options ??= new();
        CancellationToken cancel = TestContext.Current.CancellationToken;
        var accepted = new TaskCompletionSource();
        var there = new WebTransportConnection(server, options, AcceptAsync);
        var here = new WebTransportConnection(client, options, (_, _, _, _) => throw new InvalidOperationException());
        Assert.Equal("200", await AskAsync(client, here, MoqtDraft.Draft22, id: 0, (":method", "CONNECT")));
        await accepted.Task.WaitAsync(cancel);

        // The session sees these too, and lets them go: both control streams, and the request.
        await here.AcceptStreamAsync(cancel);
        await there.AcceptStreamAsync(cancel);
        await there.AcceptStreamAsync(cancel);
        return (here, there);

        async Task AcceptAsync(WebTransportConnection connection, ITransportStream stream, HttpRequestStream request, ulong id)
        {
            Assert.Equal([(":method", "CONNECT")], await request.ReadHeadersAsync(100));
            await stream.WriteAsync(HttpWriter.WriteFrame(HttpFrameType.Headers, HttpHeaders.Write((":status", "200"))), endStream: false);
            connection.Start(stream, request, id, MoqtDraft.Draft22);
            accepted.SetResult();
        }
    }

    /// <summary>Sends a request, starts the session if that's accepted, and returns the status.</summary>
    /// <param name="client">The connection.</param>
    /// <param name="session">The session over it.</param>
    /// <param name="draft">The session's draft.</param>
    /// <param name="id">The ID that the stream of the request will have.</param>
    /// <param name="headers">The headers of the request.</param>
    public static async Task<string> AskAsync(ITransportConnection client, WebTransportConnection session, MoqtDraft draft, ulong id, params (string, string)[] headers)
    {
        CancellationToken cancel = TestContext.Current.CancellationToken;
        await session.PeerSettings.WaitAsync(cancel);
        ITransportStream stream = await client.OpenStreamAsync(bidirectional: true, priority: 1, cancel);
        await stream.WriteAsync(HttpWriter.WriteFrame(HttpFrameType.Headers, HttpHeaders.Write(headers)), endStream: false);
        var reader = new HttpReader(stream.ReadAsync);
        var request = new HttpRequestStream(reader, (await reader.ReadFrameAsync())!.Value);
        string status = (await request.ReadHeadersAsync(1000))!.First(header => header.Name == ":status").Value;
        if (status == "200")
        {
            session.Start(stream, request, id, draft);
        }

        return status;
    }
}
