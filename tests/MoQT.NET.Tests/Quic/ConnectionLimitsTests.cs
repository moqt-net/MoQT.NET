using System.Collections.Concurrent;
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

    [Fact]
    public async Task An_application_can_cap_how_many_clients_connect_at_once()
    {
        await using var listener = new MoqtListener(port: 0, _certificate, new() { MaxSessions = 1 });
        QuicConnection one = await ConnectAsync(listener.Port);

        await Assert.ThrowsAsync<QuicException>(() => ConnectAsync(listener.Port).WaitAsync(TimeSpan.FromSeconds(5), Cancel));

        await one.DisposeAsync(); // Closing it frees the place.
        await using QuicConnection again = await ReconnectAsync(listener.Port);
    }

    [Fact]
    public async Task An_application_can_cap_how_many_clients_one_address_has()
    {
        await using var listener = new MoqtListener(port: 0, _certificate, new() { MaxSessionsPerAddress = 1 });
        await using QuicConnection one = await ConnectAsync(listener.Port); // From the loopback address.

        await Assert.ThrowsAsync<QuicException>(() => ConnectAsync(listener.Port).WaitAsync(TimeSpan.FromSeconds(5), Cancel));
    }

    [Fact]
    public async Task A_client_whose_handshake_fails_frees_its_place()
    {
        await using var listener = new MoqtListener(port: 0, _certificate, new() { MaxSessions = 1, HandshakeTimeout = TimeSpan.FromMilliseconds(500) });
        await using QuicConnection silent = await ConnectAsync(listener.Port); // Never starts a session, so the server gives up on it.

        await using QuicConnection next = await ReconnectAsync(listener.Port); // Its place frees once the handshake times out.
    }

    // Keeps trying until a place is free, so it doesn't rely on how soon a close frees one.
    private async Task<QuicConnection> ReconnectAsync(int port)
    {
        for (int i = 0; i < 50; i++)
        {
            try
            {
                return await ConnectAsync(port);
            }
            catch (QuicException)
            {
                await Task.Delay(100, Cancel);
            }
        }

        return await ConnectAsync(port); // Let the last failure show.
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
            new() { MaxInboundUnidirectionalStreams = Streams, MaxUnreadBytesPerStream = perStream, MaxUnreadBytes = perConnection, StreamWindow = 64 << 10 }, _certificate);
        await using QuicConnection client = await ConnectAsync(listener.Port);
        await using QuicConnection server = await listener.AcceptAsync(Cancel);
        for (int i = 0; i < Streams; i++)
        {
            QuicStream stream = await client.OpenStreamAsync(bidirectional: false, Cancel);
            _ = stream.WriteAsync(new byte[Size], endStream: false).AsTask();
        }

        var received = new ConcurrentQueue<QuicStream>();
        Task accepting = AcceptAsync();
        Task<QuicStream> another = client.OpenStreamAsync(bidirectional: false, Cancel);
        await (hasRoom ? Wait.UntilAsync(() => Arrived() == Streams * Size) : Task.Delay(1000, Cancel)); // Nothing tells that no more comes.

        Assert.False(another.IsCompleted);
        Assert.InRange(Arrived(), 1, hasRoom ? Streams * Size : Streams * Size / 2);
        await client.CloseAsync(errorCode: 0);
        await Assert.ThrowsAsync<QuicException>(() => another);
        await Assert.ThrowsAsync<QuicException>(() => accepting);

        int Arrived() => received.Sum(stream => stream.UnreadLength);

        async Task AcceptAsync()
        {
            while (true)
            {
                received.Enqueue(await server.AcceptStreamAsync(Cancel));
            }
        }
    }

    private Task<QuicConnection> ConnectAsync(int port) =>
        QuicConnection.ConnectAsync("localhost", (ushort)port, new() { TrustedCertificateFile = _trustedFile }, Cancel);
}
