namespace MoQT.NET.Tests;

public sealed class InMemoryTransportTests : TransportTests
{
    public InMemoryTransportTests() => (Client, Server) = InMemoryConnection.CreatePair();
}
