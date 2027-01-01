namespace MoQT.NET.Relay;

/// <summary>A track that the relay passes on.</summary>
/// <param name="Track">Has the subscribers.</param>
/// <param name="Accepted">Completes when its publisher has been told that the relay takes it.</param>
internal sealed record RelayedTrack(PublishedTrack Track, Task Accepted);
