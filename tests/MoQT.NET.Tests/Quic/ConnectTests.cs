using System.Net;
using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public sealed class ConnectTests : IAsyncDisposable
{
    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();
    private readonly QuicListener _listener;

    public ConnectTests()
    {
        File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());
        _listener = new(new(IPAddress.IPv6Any, 0), [MoqtDraft.Draft22, MoqtDraft.Draft18], _certificate);
    }

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    public async ValueTask DisposeAsync()
    {
        await _listener.DisposeAsync();
        _certificate.Dispose();
        File.Delete(_trustedFile);
    }

    // Section "Native QUIC": "the `authority`, `path-abempty` and `query` portions of the URI are transmitted in Setup Options".
    [Fact]
    public async Task A_client_names_the_parts_of_the_uri_and_speaks_the_newest_draft()
    {
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(Uri("/app?room=1#here"), new() { TrustedCertificateFile = _trustedFile }, Cancel);
        await using MoqtSession server = await AcceptAsync();
        await using MoqtSession client = await connecting;

        Assert.Equal(new($"localhost:{_listener.Port}", "/app?room=1"), server.PeerSetup);
        Assert.Equal(MoqtDraft.Draft22, client.Draft);
    }

    [Fact]
    public async Task An_application_can_choose_the_drafts()
    {
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(
            Uri(), new() { Drafts = [MoqtDraft.Draft18], TrustedCertificateFile = _trustedFile }, Cancel);
        await using MoqtSession server = await AcceptAsync();
        await using MoqtSession client = await connecting;

        Assert.Equal((18, 18), (client.Draft.Number, server.Draft.Number));
    }

    // Section "Termination": without an error, the code is NO_ERROR, which is 0x0.
    [Fact]
    public async Task Disposing_of_a_session_ends_it_for_both_sides()
    {
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(Uri(), new() { TrustedCertificateFile = _trustedFile }, Cancel);
        await using MoqtSession server = await AcceptAsync();
        MoqtSession client = await connecting;

        await client.DisposeAsync();
        await client.DisposeAsync();

        Assert.Equal(0ul, (await client.Closed.WaitAsync(TimeSpan.Zero, Cancel)).ErrorCode);
        Assert.Equal(0ul, (await server.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    [Fact]
    public async Task A_certificate_that_nobody_trusts_is_a_moqt_error() =>
        Assert.Null((await Assert.ThrowsAnyAsync<MoqtException>(() => MoqtSession.ConnectAsync(Uri(), cancellationToken: Cancel))).ErrorCode);

    // Section "MOQT URI Scheme". A mistake in the call comes from the task, like any other error.
    [Theory]
    [InlineData("https://localhost")]
    [InlineData("moqt:///app")]
    [InlineData("localhost")]
    [InlineData(null)]
    [InlineData("moqt://localhost", true)]
    public async Task Wrong_arguments_fail_the_task(string? uri, bool hasNoDrafts = false)
    {
        Uri? server = uri is null ? null : new Uri(uri, UriKind.RelativeOrAbsolute);
        Task connecting = MoqtSession.ConnectAsync(server!, hasNoDrafts ? new() { Drafts = [] } : new(), Cancel);

        await Assert.ThrowsAnyAsync<ArgumentException>(() => connecting);
    }

    private Uri Uri(string rest = "") => new($"moqt://localhost:{_listener.Port}{rest}");

    private async Task<MoqtSession> AcceptAsync() =>
        await MoqtSession.StartAsync(await _listener.AcceptAsync(Cancel), isServer: true, new(), Cancel);
}
