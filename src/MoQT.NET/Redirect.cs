namespace MoQT.NET;

/// <summary>Section "Redirect Structure": where to ask instead. An empty URI means the same session.</summary>
internal sealed record Redirect(string Uri, TrackName Track);
