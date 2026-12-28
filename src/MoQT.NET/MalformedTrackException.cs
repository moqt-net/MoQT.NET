namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Malformed Tracks": a track that nobody can use, though its session goes on.</summary>
internal sealed class MalformedTrackException(string message) : MoqtException(message);
