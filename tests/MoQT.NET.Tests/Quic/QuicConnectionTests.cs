using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public class QuicConnectionTests
{
    private static readonly MoqtDraft[] s_drafts = [MoqtDraft.Draft22, MoqtDraft.Draft18];

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Connecting_fails_when_the_server_refuses()
    {
        using X509Certificate2 certificate = TestCertificate.Create();
        using var listener = new QuicListener(new IPEndPoint(IPAddress.IPv6Any, 0), s_drafts, certificate);

        await Assert.ThrowsAsync<QuicException>(() => QuicConnection.ConnectAsync("localhost", listener.Port, s_drafts, null, Cancel));
    }

    [Fact]
    public async Task Connecting_to_port_0_fails() =>
        await Assert.ThrowsAsync<QuicException>(() => QuicConnection.ConnectAsync("localhost", 0, s_drafts, null, Cancel));

    [Fact]
    public async Task Connecting_can_be_cancelled()
    {
        using var silent = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        ushort port = (ushort)((IPEndPoint)silent.Client.LocalEndPoint!).Port;
        using var cancelled = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            QuicConnection.ConnectAsync("127.0.0.1", port, s_drafts, null, cancelled.Token));
    }
}
