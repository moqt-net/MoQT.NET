namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Subscriptions": a track that this side sends to one subscriber.</summary>
internal sealed class Publication(RequestStream request, ulong trackAlias)
{
    /// <summary>The number that the track's objects name it by. No other track in the session gets it.</summary>
    public ulong TrackAlias { get; } = trackAlias;

    /// <summary>Tells the subscriber that there won't be anything new.</summary>
    public ValueTask EndAsync(PublishDoneMessage reason)
    {
        reason.Write(request.Writer);
        return request.SendAsync(endStream: true);
    }
}
