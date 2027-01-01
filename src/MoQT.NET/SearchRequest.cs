namespace MoQT.NET;

/// <summary>Drafts 18, 22 and 23, section "Subscribing to Namespaces": the other side wants to know which namespaces there are, and waits for an answer to that.</summary>
/// <param name="prefix">What they start with, as the name of a track without a name.</param>
/// <param name="request">The request.</param>
/// <param name="accept">Starts to tell about those in a list that a filter lets through.</param>
internal sealed class SearchRequest(TrackName prefix, RequestStream request, Action<PublishedNamespaces, Func<TrackName, bool>> accept)
{
    public TrackName Prefix => prefix;

    /// <summary>Tells about the namespaces in a list, now and later, until the other side cancels.</summary>
    /// <param name="namespaces">The list.</param>
    /// <param name="isVisible">Whether the other side can know about one.</param>
    public void Accept(PublishedNamespaces namespaces, Func<TrackName, bool> isVisible) => accept(namespaces, isVisible);

    public Task RejectAsync(RequestError error, string reason = "") => request.SendAsync(new RequestErrorMessage(error, reason).Write, endStream: true);
}
