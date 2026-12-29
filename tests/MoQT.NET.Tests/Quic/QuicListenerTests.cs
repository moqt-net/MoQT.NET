using System.Collections.Concurrent;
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
    public void Listening_on_port_0_picks_a_free_port(string address)
    {
        using QuicListener first = Listen(address, port: 0);
        using QuicListener second = Listen(address, port: 0);

        Assert.NotEqual(0, first.Port);
        Assert.NotEqual(first.Port, second.Port);
    }

    [Fact]
    public void A_port_is_taken_until_its_listener_is_disposed()
    {
        QuicListener first = Listen("127.0.0.1", port: 0);
        QuicException error = Assert.Throws<QuicException>(() => Listen("127.0.0.1", first.Port));
        Assert.Contains($"port {first.Port}, which another program may use", error.Message);

        first.Dispose();
        first.Dispose(); // Does nothing.

        Listen("127.0.0.1", first.Port).Dispose();
    }

    [Fact]
    public async Task A_client_is_refused_when_there_is_no_room()
    {
        using var full = new QuicListener(new(IPAddress.IPv6Any, 0), new(), [_certificate], () => false, _ => Assert.Fail("It wasn't refused."));
        CancellationToken cancel = TestContext.Current.CancellationToken;

        await Assert.ThrowsAsync<QuicException>(
            () => QuicConnection.ConnectAsync("localhost", full.Port, new(), cancel).WaitAsync(TimeSpan.FromSeconds(5), cancel));
    }

    // MsQuic tells about new connections on several threads.
    [Fact]
    public async Task Clients_that_come_together_cant_pass_the_limit()
    {
        var accepted = new ConcurrentBag<QuicConnection>();
        using var listener = new QuicListener(new(IPAddress.IPv6Any, 0), new(), [_certificate], HasRoom, accepted.Add);
        CancellationToken cancel = TestContext.Current.CancellationToken;

        await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => // They all fail, because none trusts the certificate.
            Assert.ThrowsAsync<QuicException>(() => QuicConnection.ConnectAsync("localhost", listener.Port, new(), cancel))));

        await Assert.Single(accepted).DisposeAsync();

        bool HasRoom()
        {
            bool isFirst = accepted.IsEmpty;
            Thread.Sleep(10); // Only makes it more likely that they meet.
            return isFirst;
        }
    }

    private QuicListener Listen(string address, int port) =>
        new(new IPEndPoint(IPAddress.Parse(address), port), new(), [_certificate], () => true, _ => { });
}
