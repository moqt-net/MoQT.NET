using System.Net;
using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

/// <summary>In a class of its own, because it takes a while and other classes can run at the same time.</summary>
public class QuietConnectionTests
{
    // RFC 9000, section 10.1.2, "Deferring Idle Timeout": a PING keeps a connection open. Without one, MsQuic closes it after 30 seconds.
    [Fact]
    public async Task A_connection_stays_open_when_nobody_sends_anything()
    {
        using X509Certificate2 certificate = TestCertificate.Create();
        string trustedFile = Path.GetTempFileName();
        File.WriteAllText(trustedFile, certificate.ExportCertificatePem());
        await using var listener = new QuicListener(new(IPAddress.IPv6Any, 0), [MoqtDraft.Draft22], certificate);
        await using QuicConnection client = await QuicConnection.ConnectAsync(
            "localhost", listener.Port, [MoqtDraft.Draft22], trustedFile, TestContext.Current.CancellationToken);

        await Assert.ThrowsAsync<TimeoutException>(() => client.Closed.WaitAsync(TimeSpan.FromSeconds(35), TestContext.Current.CancellationToken));

        File.Delete(trustedFile);
    }
}
