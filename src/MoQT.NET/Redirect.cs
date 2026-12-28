namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Redirect Structure": where to ask instead. An empty URI means the same session.</summary>
internal sealed record Redirect(string Uri, TrackName Track);
