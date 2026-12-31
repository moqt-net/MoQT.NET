namespace MoQT.NET.Relay;

/// <summary>A client that wants to use the relay.</summary>
/// <param name="RequestedAddress">The address that it asked for, which can have a token in its path or query. See <see cref="MoqtSession.RequestedAddress"/>.</param>
/// <param name="Origin">The website whose page connected, if it's a browser. See <see cref="MoqtSession.Origin"/>.</param>
public sealed record RelayVisitor(Uri? RequestedAddress, string? Origin);
