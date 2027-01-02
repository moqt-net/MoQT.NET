using System.Net;
using System.Net.Sockets;

namespace MoQT.NET.Tests.Quic;

/// <summary>Passes packets between a client and a server on this computer, until it's cut. Neither side hears of that.</summary>
internal sealed class TestWire : IDisposable
{
    private readonly UdpClient _toClient = new(AddressFamily.InterNetworkV6) { Client = { DualMode = true } }; // Because "localhost" can be either.
    private readonly UdpClient _toServer = new(new IPEndPoint(IPAddress.Loopback, 0));
    private volatile IPEndPoint? _client;
    private volatile bool _isCut;

    /// <param name="server">The server's port.</param>
    public TestWire(int server)
    {
        _toClient.Client.Bind(new IPEndPoint(IPAddress.IPv6Any, 0));
        _toServer.Connect(IPAddress.Loopback, server);
        _ = PassAsync(_toClient, (packet, from) =>
        {
            _client = from;
            return _toServer.SendAsync(packet);
        });
        _ = PassAsync(_toServer, (packet, _) => _toClient.SendAsync(packet, _client));
    }

    /// <summary>Where the client has to connect to.</summary>
    public int Port => ((IPEndPoint)_toClient.Client.LocalEndPoint!).Port;

    public void Cut() => _isCut = true;

    public void Dispose()
    {
        _toClient.Dispose();
        _toServer.Dispose();
    }

    private async Task PassAsync(UdpClient from, Func<byte[], IPEndPoint, ValueTask<int>> send)
    {
        try
        {
            while (!_isCut)
            {
                UdpReceiveResult packet = await from.ReceiveAsync();
                await (_isCut ? default : send(packet.Buffer, packet.RemoteEndPoint));
            }
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            // One of the sides has gone, or the test is over.
        }
    }
}
