using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public sealed class QuicConnectionTests : IDisposable
{
    private static readonly MoqtDraft[] s_bothDrafts = [MoqtDraft.Draft22, MoqtDraft.Draft18];

    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();

    public QuicConnectionTests() => File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    public void Dispose()
    {
        _certificate.Dispose();
        File.Delete(_trustedFile);
    }

    // Drafts 18 and 22, section "Session establishment": the draft is agreed through ALPN.
    [Theory]
    [InlineData(22, 22, 18)]
    [InlineData(18, 18)]
    public async Task Both_sides_agree_on_the_newest_draft_they_share(int agreed, params int[] server)
    {
        await using QuicListener listener = Listen([.. server.Cast<MoqtDraft>()]);
        await using QuicConnection client = await ConnectAsync(listener, s_bothDrafts);
        await using QuicConnection accepted = await listener.AcceptAsync(Cancel);

        Assert.Equal((MoqtDraft)agreed, client.Draft);
        Assert.Equal((MoqtDraft)agreed, accepted.Draft);
    }

    [Fact]
    public async Task Connecting_fails_without_a_shared_draft()
    {
        await using QuicListener listener = Listen(MoqtDraft.Draft18);

        await Assert.ThrowsAsync<QuicException>(() => ConnectAsync(listener, [MoqtDraft.Draft22]));
    }

    [Theory]
    [InlineData("localhost", false)]
    [InlineData("127.0.0.1", true)]
    public async Task Connecting_fails_when_the_certificate_is_untrusted_or_for_another_host(string host, bool trusted)
    {
        await using QuicListener listener = Listen(s_bothDrafts);

        await Assert.ThrowsAsync<QuicException>(() =>
            QuicConnection.ConnectAsync(host, listener.Port, s_bothDrafts, trusted ? _trustedFile : null, Cancel));

        // The same listener takes a client that trusts the certificate and uses the right name.
        await using QuicConnection client = await ConnectAsync(listener, s_bothDrafts);
    }

    [Fact]
    public async Task Connecting_to_port_0_fails() =>
        await Assert.ThrowsAsync<QuicException>(() => QuicConnection.ConnectAsync("localhost", 0, s_bothDrafts, _trustedFile, Cancel));

    [Fact]
    public async Task Connecting_can_be_cancelled()
    {
        using var silent = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        ushort port = (ushort)((IPEndPoint)silent.Client.LocalEndPoint!).Port;
        using var cancelled = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            QuicConnection.ConnectAsync("127.0.0.1", port, s_bothDrafts, _trustedFile, cancelled.Token));
    }

    // Drafts 18 and 22, section "Termination": CONNECTION_CLOSE carries the reason. 0x3 is PROTOCOL_VIOLATION.
    [Fact]
    public async Task Closing_tells_the_other_side_why()
    {
        await using QuicListener listener = Listen(s_bothDrafts);
        await using QuicConnection client = await ConnectAsync(listener, s_bothDrafts);
        await using QuicConnection accepted = await listener.AcceptAsync(Cancel);

        await client.CloseAsync(0x3);

        Assert.Equal(0x3ul, (await accepted.Closed.WaitAsync(Cancel)).ErrorCode);
        Assert.Null((await client.Closed).ErrorCode);
    }

    [Fact]
    public async Task Disposing_a_listener_closes_only_the_connections_nobody_accepted()
    {
        QuicListener listener = Listen(s_bothDrafts);
        await using QuicConnection first = await ConnectAsync(listener, s_bothDrafts);
        await using QuicConnection accepted = await listener.AcceptAsync(Cancel);
        await using QuicConnection second = await ConnectAsync(listener, s_bothDrafts);
        await using QuicConnection third = await ConnectAsync(listener, s_bothDrafts);

        await listener.DisposeAsync();

        await Task.WhenAll(second.Closed, third.Closed).WaitAsync(Cancel);
        Assert.False(first.Closed.IsCompleted);
    }

    private QuicListener Listen(params MoqtDraft[] drafts) =>
        new(new IPEndPoint(IPAddress.IPv6Any, 0), drafts, _certificate);

    private Task<QuicConnection> ConnectAsync(QuicListener listener, MoqtDraft[] drafts) =>
        QuicConnection.ConnectAsync("localhost", listener.Port, drafts, _trustedFile, Cancel);
}
