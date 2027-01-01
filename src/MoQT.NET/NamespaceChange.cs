namespace MoQT.NET;

/// <summary>A namespace that the other side has now, or doesn't have any more. See <see cref="MoqtSession.FindNamespacesAsync"/>.</summary>
/// <param name="Namespace">All of its fields, as in <see cref="TrackName"/>. There can be tracks in it, and in others that start with these fields.</param>
/// <param name="IsPublished">Whether it has come. If it's gone, the other side wants no new subscriptions to its tracks, and the ones that run go on.</param>
public sealed record NamespaceChange(IReadOnlyList<string> Namespace, bool IsPublished);
