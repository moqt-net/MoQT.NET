using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public sealed class MoqtListenerTests : IAsyncDisposable
{
    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();
    private readonly MoqtListener _listener;

    public MoqtListenerTests()
    {
        File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());
        _listener = new(port: 0, _certificate);
    }

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    public async ValueTask DisposeAsync()
    {
        await _listener.DisposeAsync();
        await _listener.DisposeAsync(); // Does nothing.
        _certificate.Dispose();
        File.Delete(_trustedFile);
    }

    [Fact]
    public async Task What_is_wrong_shows_at_the_start()
    {
        using X509Certificate2 withoutKey = X509CertificateLoader.LoadCertificate(_certificate.RawData);

        Assert.Throws<ArgumentException>(() => new MoqtListener(0, withoutKey));
        Assert.Throws<ArgumentException>(() => _listener.UseCertificate(withoutKey));
        Assert.Throws<ArgumentOutOfRangeException>(() => new MoqtListener(100_000, _certificate));
        Assert.Contains($"port {_listener.Port}", Assert.ThrowsAny<MoqtException>(() => new MoqtListener(_listener.Port, _certificate)).Message);
        await using MoqtSession client = await ConnectAsync(); // The first one still works.
    }

    // Drafts 18 and 22, section "Session initialization": "Each peer opens one control stream beginning with a SETUP message." Unless it doesn't.
    [Fact]
    public async Task Both_sides_have_10_seconds_to_start_a_session()
    {
        using var silentServer = new TestListener(new(), _certificate);
        Task<MoqtSession> connecting = ConnectAsync(silentServer.Port);
        await using QuicConnection silentClient = await ConnectSilentlyAsync();

        await Assert.ThrowsAsync<TimeoutException>(() => Task.WhenAny(connecting, silentClient.Closed).WaitAsync(TimeSpan.FromSeconds(8), Cancel));

        await silentClient.Closed.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        await Assert.ThrowsAsync<MoqtException>(() => connecting);
    }

    // A client that never sends its setup message mustn't hold up the others.
    [Fact]
    public async Task A_client_that_fails_to_start_doesnt_disturb_the_others()
    {
        var failed = new TaskCompletionSource<MoqtException>();
        _listener.ClientFailed += (_, e) => failed.TrySetResult(e);
        await using QuicConnection silent = await ConnectSilentlyAsync();
        await using QuicConnection leaving = await ConnectSilentlyAsync();

        await using MoqtSession client = await ConnectAsync();
        await using MoqtSession server = await _listener.FirstAsync(Cancel);
        await leaving.CloseAsync(errorCode: 7);

        Assert.Equal(7ul, (await failed.Task.WaitAsync(TimeSpan.FromSeconds(5), Cancel)).ErrorCode);
        Assert.False(silent.Closed.IsCompleted);
    }

    [Fact]
    public async Task Disposing_of_it_only_closes_the_sessions_that_nobody_has_taken()
    {
        await using MoqtSession taken = await ConnectAsync();
        await using MoqtSession server = await _listener.FirstAsync(Cancel);
        await using MoqtSession waiting = await ConnectAsync();
        await using QuicConnection starting = await ConnectSilentlyAsync();

        await _listener.DisposeAsync();

        await Task.WhenAll(waiting.Closed, starting.Closed).WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        Assert.False(taken.Closed.IsCompleted);
        Assert.Empty(await _listener.ToListAsync(Cancel));
    }

    [Fact]
    public async Task A_new_certificate_is_for_new_clients()
    {
        await using MoqtSession before = await ConnectAsync();
        using X509Certificate2 other = TestCertificate.Create();

        _listener.UseCertificate(other);

        await Assert.ThrowsAnyAsync<MoqtException>(ConnectAsync); // It still trusts only the old one.
        File.WriteAllText(_trustedFile, other.ExportCertificatePem());
        await using MoqtSession after = await ConnectAsync();
        Assert.False(before.Closed.IsCompleted);
    }

    // MsQuic reads as many drafts as it's told, so the number mustn't change on the way.
    [Fact]
    public async Task Changing_the_list_of_drafts_doesnt_change_a_listener()
    {
        List<MoqtDraft> drafts = [MoqtDraft.Draft18, MoqtDraft.Draft22];
        await using var listener = new MoqtListener(port: 0, _certificate, new() { Drafts = drafts });
        drafts.Clear();
        listener.UseCertificate(_certificate);

        await using MoqtSession client = await ConnectAsync(listener.Port);

        Assert.Equal(MoqtDraft.Draft22, client.Draft);
    }

    // Most certificates come from an authority like Let's Encrypt, whose root the client trusts, but not the intermediate one between them.
    [Fact]
    public async Task A_client_gets_the_intermediate_certificates_too()
    {
        using X509Certificate2 root = TestCertificate.CreateAuthority("root");
        using X509Certificate2 intermediate = TestCertificate.CreateAuthority("intermediate", root);
        using X509Certificate2 own = TestCertificate.Create(intermediate);
        await File.WriteAllTextAsync(_trustedFile, root.ExportCertificatePem(), Cancel);
        await using var listener = new MoqtListener(port: 0, own);
        await Assert.ThrowsAnyAsync<MoqtException>(() => ConnectAsync(listener.Port));

        using X509Store? store = OperatingSystem.IsWindows() ? new(StoreName.CertificateAuthority, StoreLocation.CurrentUser, OpenFlags.ReadWrite) : null;
        using X509Certificate2 installed = X509CertificateLoader.LoadCertificate(intermediate.RawData);
        store?.Add(installed); // Which is where Windows takes them from.
        try
        {
            listener.UseCertificate(own, [own, intermediate]);

            await using MoqtSession session = await ConnectAsync(listener.Port);
        }
        finally
        {
            store?.Remove(installed);
        }
    }

    // A server can renew its certificate at the moment it shuts down. Freeing something twice would end the whole process here.
    [Fact]
    public async Task A_new_certificate_comes_too_late_for_a_listener_that_is_over()
    {
        for (int i = 0; i < 5; i++)
        {
            var listener = new MoqtListener(port: 0, _certificate);
            var renewing = Task.Run(RenewForEver, Cancel);
            await Task.Delay(i * 5, Cancel);
            await listener.DisposeAsync();
            await Assert.ThrowsAsync<ObjectDisposedException>(() => renewing.WaitAsync(TimeSpan.FromSeconds(5), Cancel));

            void RenewForEver()
            {
                while (true)
                {
                    listener.UseCertificate(_certificate);
                }
            }
        }
    }

    private Task<MoqtSession> ConnectAsync() => ConnectAsync(_listener.Port);

    private Task<MoqtSession> ConnectAsync(int port) =>
        MoqtSession.ConnectAsync(new Uri($"moqt://localhost:{port}"), new() { TrustedCertificateFile = _trustedFile }, Cancel);

    private Task<QuicConnection> ConnectSilentlyAsync() =>
        QuicConnection.ConnectAsync("localhost", (ushort)_listener.Port, new() { TrustedCertificateFile = _trustedFile }, Cancel);
}
