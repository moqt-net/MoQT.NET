namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "SUBSCRIBE": the other side asks for a track, and waits for one of the answers here.</summary>
internal sealed class SubscribeRequest(RequestStream request, SubscribeMessage message, MoqtDraft draft, Func<ulong> nextAlias)
{
    public SubscribeMessage Message { get; } = message;

    /// <summary>Agrees to send the track.</summary>
    /// <param name="parameters">When the subscription expires, and where the track is.</param>
    /// <param name="properties">The track's own properties, as keys and values.</param>
    public async Task<Publication> AcceptAsync(MessageParameters parameters, byte[] properties)
    {
        ulong alias = nextAlias();
        new SubscribeOkMessage(alias, parameters, properties).Write(request.Writer, draft);
        await request.SendAsync().ConfigureAwait(false);
        return new(request, alias);
    }

    public ValueTask RejectAsync(RequestErrorMessage error) => request.RejectAsync(error);
}
