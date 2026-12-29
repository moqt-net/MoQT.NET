using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public sealed class ConnectionLimitsTests : IDisposable
{
    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();

    public ConnectionLimitsTests() => File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    public void Dispose()
    {
        _certificate.Dispose();
        File.Delete(_trustedFile);
    }

    [Fact]
    public async Task An_application_can_choose_how_long_a_session_takes_to_start()
    {
        var limit = TimeSpan.FromMilliseconds(500);
        await using var listener = new MoqtListener(port: 0, _certificate, new() { HandshakeTimeout = limit });
        using var silentServer = new TestListener(new(), _certificate);
        await using QuicConnection silentClient = await ConnectAsync(listener.Port);
        Task<MoqtSession> connecting = MoqtSession.ConnectAsync(
            new($"moqt://localhost:{silentServer.Port}"), new() { HandshakeTimeout = limit, TrustedCertificateFile = _trustedFile }, Cancel);

        await silentClient.Closed.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        await Assert.ThrowsAsync<MoqtException>(() => connecting.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
    }

    [Fact]
    public async Task An_application_can_choose_how_many_clients_wait()
    {
        await using var listener = new MoqtListener(port: 0, _certificate, new() { ListenBacklog = 1 });
        await using QuicConnection starting = await ConnectAsync(listener.Port);

        await Assert.ThrowsAsync<QuicException>(() => ConnectAsync(listener.Port).WaitAsync(TimeSpan.FromSeconds(5), Cancel));
    }

    // RFC 9000, sections 4.1 and 4.6: a receiver limits how much and how many streams the other side sends.
    [Theory]
    [InlineData(64 << 10, 64 << 10, true)] // Each stream can take all of its bytes ahead.
    [InlineData(4 << 10, 16 << 20, true)] // The connection has room for them.
    [InlineData(4 << 10, 64 << 10, false)]
    public async Task An_application_can_choose_how_much_the_other_side_sends(int perStream, int perConnection, bool hasRoom)
    {
        const int Streams = 10;
        const int Size = 60_000;
        using var listener = new TestListener(
            new() { MaxInboundUnidirectionalStreams = Streams, MaxUnreadBytesPerStream = perStream, MaxUnreadBytes = perConnection }, _certificate);
        await using QuicConnection client = await ConnectAsync(listener.Port);
        await using QuicConnection server = await listener.AcceptAsync(Cancel);
        for (int i = 0; i < Streams; i++)
        {
            QuicStream stream = await client.OpenStreamAsync(bidirectional: false, Cancel);
            _ = stream.WriteAsync(new byte[Size], endStream: false).AsTask();
        }

        Task<QuicStream> another = client.OpenStreamAsync(bidirectional: false, Cancel);
        await Task.Delay(1000, Cancel);
        Assert.False(another.IsCompleted);
        await client.CloseAsync(errorCode: 0);

        int arrived = 0;
        await Assert.ThrowsAsync<QuicException>(async () =>
        {
            while (true)
            {
                QuicStream stream = await server.AcceptStreamAsync(Cancel);
                await Assert.ThrowsAsync<QuicException>(async () =>
                {
                    while (true)
                    {
                        arrived += await stream.ReadAsync(new byte[Size]);
                    }
                });
            }
        });
        Assert.InRange(arrived, hasRoom ? Streams * Size : 1, hasRoom ? Streams * Size : Streams * Size / 2);
        await Assert.ThrowsAsync<QuicException>(() => another);
    }

    private Task<QuicConnection> ConnectAsync(int port) =>
        QuicConnection.ConnectAsync("localhost", (ushort)port, new() { TrustedCertificateFile = _trustedFile }, Cancel);
}
