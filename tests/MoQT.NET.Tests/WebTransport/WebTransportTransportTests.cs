namespace MoQT.NET.Tests.WebTransport;

/// <summary>A session has to work over WebTransport as it does over plain QUIC.</summary>
public sealed class WebTransportTransportTests : TransportTests, IAsyncLifetime
{
    public async ValueTask InitializeAsync()
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair();
        (Client, Server) = await WebTransportPair.ConnectAsync(client, server);
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
