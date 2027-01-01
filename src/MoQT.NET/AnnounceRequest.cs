namespace MoQT.NET;

/// <summary>Drafts 18, 22 and 23, section "Publishing Namespaces": the other side has tracks in a namespace, and waits for an answer to that.</summary>
/// <param name="name">The namespace, as the name of a track without a name.</param>
/// <param name="request">The request.</param>
/// <param name="draft">The session's draft.</param>
internal sealed class AnnounceRequest(TrackName name, RequestStream request, MoqtDraft draft)
{
    public TrackName Namespace => name;

    /// <summary>Completes when it's over, because one of the sides has cancelled it, it was refused, or the session has ended.</summary>
    public Task Ended => request.Ended;

    public Task AcceptAsync() => request.SendAsync(writer => new RequestOkMessage(new()).Write(writer, draft, ParameterScope.PublishOk));

    public Task RejectAsync(RequestError error, string reason = "") => request.SendAsync(new RequestErrorMessage(error, reason).Write, endStream: true);
}
