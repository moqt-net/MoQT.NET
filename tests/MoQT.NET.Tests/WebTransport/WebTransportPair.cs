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
        await here.PeerSettings.WaitAsync(cancel);

        ITransportStream stream = await client.OpenStreamAsync(bidirectional: true, priority: 1, cancel);
        await stream.WriteAsync(HttpWriter.WriteFrame(HttpFrameType.Headers, HttpHeaders.Write((":method", "CONNECT"))), endStream: false);
        var reader = new HttpReader(stream.ReadAsync);
        var request = new HttpRequestStream(reader, (await reader.ReadFrameAsync())!.Value);
        Assert.Equal([(":status", "200")], await request.ReadHeadersAsync(100));
        here.Start(stream, request, id: 0, MoqtDraft.Draft22);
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
}
