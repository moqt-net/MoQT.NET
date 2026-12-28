using System.Net;
using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public sealed class QuicListenerTests : IDisposable
{
    private readonly X509Certificate2 _certificate = TestCertificate.Create();

    public void Dispose() => _certificate.Dispose();

    [Theory]
    [InlineData("::")]
    [InlineData("127.0.0.1")]
    public async Task Listening_on_port_0_picks_a_free_port(string address)
    {
        await using QuicListener first = Listen(address, port: 0);
        await using QuicListener second = Listen(address, port: 0);

        Assert.NotEqual(0, first.Port);
        Assert.NotEqual(first.Port, second.Port);
    }

    [Fact]
    public async Task A_port_is_taken_until_its_listener_is_disposed()
    {
        QuicListener first = Listen("127.0.0.1", port: 0);
        Assert.Throws<QuicException>(() => Listen("127.0.0.1", first.Port));

        await first.DisposeAsync();
        await first.DisposeAsync(); // Does nothing.

        await Listen("127.0.0.1", first.Port).DisposeAsync();
    }

    private QuicListener Listen(string address, int port) =>
        new(new IPEndPoint(IPAddress.Parse(address), port), [MoqtDraft.Draft22], _certificate);
}
