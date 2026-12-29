using System.Diagnostics;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;

namespace MoQT.NET.Tests.Quic;

/// <summary>
/// Opens a page in a real browser. The variable BROWSER is the command that does it, and the address of the page comes after that.
/// Without the variable, these tests are skipped.
/// </summary>
public sealed class BrowserTests : IAsyncLifetime
{
    // It gives every message that arrives to the server, and does what the answer says.
    private const string Script = """
        const send = (name, body) => fetch(name, { method: 'POST', body });
        const bytes = async name => new Uint8Array(await (await fetch(name)).arrayBuffer());
        const streams = []; // So that the browser doesn't end those that are still open.
        async function open(stream, content) {
            const writer = (stream.writable ?? stream).getWriter();
            streams.push(stream, writer);
            await writer.write(content);
            return writer;
        }
        async function run() {
            const session = new WebTransport(`https://localhost:${port}/moq?token=%2f{1}`, {
                protocols: [protocol], serverCertificateHashes: [{ algorithm: 'sha-256', value: new Uint8Array(hash) }] });
            session.closed.then(info => send('closed', info.closeCode), () => {});
            await session.ready;
            await open(await session.createUnidirectionalStream(), await bytes('setup'));
            await open(await session.createBidirectionalStream(), await bytes('subscribe'));
            const publishing = await session.createBidirectionalStream();
            await open(publishing, await bytes('publish'));
            await publishing.readable.getReader().read(); // The answer.
            const group = await open(await session.createUnidirectionalStream(), await bytes('group'));
            await group.close();
            const incoming = session.incomingUnidirectionalStreams.getReader();
            await incoming.read(); // The control stream.
            const { value } = await incoming.read();
            await send('received', await new Response(value).arrayBuffer());
            if ((await bytes('close')).length > 0) {
                session.close({ closeCode: 7, reason: 'bye' });
            }
        }
        run().catch(error => send('failed', `${error}`));
        """;

    private static readonly TrackName s_fromServer = new(["a"], "b");
    private static readonly TrackName s_fromPage = new(["a"], "c");

    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly WebApplication _app;
    private readonly Dictionary<string, TaskCompletionSource<byte[]>> _posts = new[] { "closed", "failed", "received" }.ToDictionary(name => name, _ => new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously));
    private readonly Dictionary<string, byte[]> _files = [];
    private Process? _browser;

    public BrowserTests()
    {
        WebApplicationBuilder builder = WebApplication.CreateSlimBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        _app = builder.Build();
        _app.MapGet("/{file}", (string file) => _files.TryGetValue(file, out byte[]? content) ? Results.Bytes(content, file == "page" ? "text/html" : null) : Results.NotFound());
        _app.MapPost("/{name}", async (string name, HttpRequest request) =>
        {
            using var body = new MemoryStream();
            await request.Body.CopyToAsync(body);
            _posts[name].TrySetResult(body.ToArray());
        });
    }

    public static bool HasNoBrowser => Command is null;

    private static string? Command => Environment.GetEnvironmentVariable("BROWSER");

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await _app.StartAsync(Cancel);

    public async ValueTask DisposeAsync()
    {
        _browser?.Kill(entireProcessTree: true);
        _browser?.Dispose();
        await _app.DisposeAsync();
        _certificate.Dispose();
    }

    [Theory(Skip = "There is no browser.", SkipWhen = nameof(HasNoBrowser))]
    [InlineData(18, true)]
    [InlineData(22, false)]
    public async Task A_page_can_follow_a_track_and_publish_one(int number, bool isClosedByPage)
    {
        MoqtDraft draft = number == 18 ? MoqtDraft.Draft18 : MoqtDraft.Draft22;
        await using var listener = new MoqtListener(port: 0, _certificate, new() { AllowedOrigins = [Website("localhost")], AcceptsOffers = true });
        _files["setup"] = Write(writer => new SetupMessage().Write(writer));
        _files["subscribe"] = Write(writer => new SubscribeMessage(RequestId: 0, s_fromServer, new()).Write(writer, draft));
        _files["publish"] = Write(writer => new PublishMessage(RequestId: 2, s_fromPage, TrackAlias: 5, new(), Properties: []).Write(writer, draft));
        _files["group"] = Write(writer =>
        {
            new SubgroupHeader(TrackAlias: 5, GroupId: 0, SubgroupId: 0, Priority: null, HasProperties: false, EndsGroup: true, StartsSubgroup: true).Write(writer);
            writer.WriteNumber(0); // The object's ID.
            writer.WriteString("from the page");
        });
        _files["close"] = isClosedByPage ? [1] : [];

        OpenPage(listener, draft, "localhost");

        MoqtSession session = await UnlessPageFailsAsync(listener.FirstAsync(Cancel).AsTask());
        Assert.Equal((draft, Website("localhost"), "/moq?token=%2f{1}"), (session.Draft, session.Origin, session.RequestedAddress!.PathAndQuery));
        SubscribeRequest request = await UnlessPageFailsAsync(session.ReadRequestsAsync(Cancel).FirstAsync(Cancel).AsTask());
        await using var published = new PublishedTrack(s_fromServer);
        await request.AcceptAsync(published);
        await using (GroupWriter group = published.StartGroup())
        {
            await group.WriteAsync("from the server"u8.ToArray(), Cancel);
        }

        PublishRequest offer = await UnlessPageFailsAsync(session.ReadOffersAsync(Cancel).FirstAsync(Cancel).AsTask());
        SubscribedTrack track = await offer.AcceptAsync();
        Assert.Equal("from the page", Encoding.UTF8.GetString((await track.FirstAsync(Cancel)).Payload.Span));
        Assert.EndsWith("from the server", await WaitForAsync("received"), StringComparison.Ordinal);
        if (isClosedByPage)
        {
            ulong? code = (await session.Closed.WaitAsync(Cancel)).ErrorCode;

            // Firefox 162 closes the connection right after giving its reason. If both arrive together, MsQuic drops the reason.
            Assert.True(code == 7 || (code is null && Command!.Contains("firefox", StringComparison.OrdinalIgnoreCase)), $"The code is {code}.");
        }

        await session.DisposeAsync();
        Assert.Equal(isClosedByPage ? "7" : "0", await WaitForAsync("closed"));
    }

    [Fact(Skip = "There is no browser.", SkipWhen = nameof(HasNoBrowser))]
    public async Task A_page_of_another_website_is_refused()
    {
        await using var listener = new MoqtListener(port: 0, _certificate, new() { AllowedOrigins = [Website("localhost")] });
        var refused = new TaskCompletionSource<MoqtException>(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.ClientFailed += (_, error) => refused.TrySetResult(error);

        OpenPage(listener, MoqtDraft.Draft22, "127.0.0.1");

        await WaitForAsync("failed");
        Assert.Equal(Website("127.0.0.1"), Assert.IsType<OriginRefusedException>(await refused.Task.WaitAsync(Cancel)).Origin);
    }

    private static byte[] Write(Action<MessageWriter> write)
    {
        var writer = new MessageWriter();
        write(writer);
        return writer.Written.ToArray();
    }

    private string Website(string host) => $"http://{host}:{new Uri(_app.Urls.First()).Port}";

    private async Task<string> WaitForAsync(string name) => Encoding.UTF8.GetString(await UnlessPageFailsAsync(_posts[name].Task));

    private async Task<T> UnlessPageFailsAsync<T>(Task<T> task)
    {
        Task<byte[]> failed = _posts["failed"].Task;
        if (await Task.WhenAny(task, failed).WaitAsync(Cancel) != task)
        {
            Assert.Fail($"The page failed: {Encoding.UTF8.GetString(await failed)}");
        }

        return await task;
    }

    private void OpenPage(MoqtListener listener, MoqtDraft draft, string host)
    {
        string hash = string.Join(',', SHA256.HashData(_certificate.RawData));
        _files["page"] = Encoding.UTF8.GetBytes(
            $"<!doctype html><script>const port = {listener.Port}, protocol = 'moqt-{draft.Number}', hash = [{hash}];\n{Script}</script>");
        string[] command = Command!.Split(' ');
        _browser = Process.Start(command[0], [.. command[1..], $"{Website(host)}/page"]);
    }
}
