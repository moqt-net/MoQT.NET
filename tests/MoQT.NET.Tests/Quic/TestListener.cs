using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

/// <summary>Accepts connections without starting a session on them.</summary>
internal sealed class TestListener : IDisposable
{
    private readonly Channel<QuicConnection> _connections = Channel.CreateUnbounded<QuicConnection>();
    private readonly QuicListener _listener;

    public TestListener(MoqtOptions options, X509Certificate2 certificate) =>
        _listener = new(new(IPAddress.IPv6Any, 0), options, [certificate], () => true, connection => _connections.Writer.TryWrite(connection));

    public ushort Port => _listener.Port;

    public async Task<QuicConnection> AcceptAsync(CancellationToken cancellationToken)
    {
        QuicConnection connection = await _connections.Reader.ReadAsync(cancellationToken);
        await connection.Connected;
        return connection;
    }

    public void Dispose() => _listener.Dispose();
}
