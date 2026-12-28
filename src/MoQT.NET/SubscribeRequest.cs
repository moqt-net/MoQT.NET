namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "SUBSCRIBE": the other side asks for a track, and waits for one of the answers here.</summary>
internal sealed class SubscribeRequest(
    SubscribeMessage message, RequestStream request, Func<MessageParameters, byte[], Task<Publication>> accept, Action onReject)
{
    public SubscribeMessage Message { get; } = message;

    /// <summary>Agrees to send the track.</summary>
    /// <param name="parameters">When the subscription expires, and the largest object that the track has had.</param>
    /// <param name="properties">The track's own properties, as keys and values.</param>
    public async Task<Publication> AcceptAsync(MessageParameters parameters, byte[] properties) =>
        await accept(parameters, properties).ConfigureAwait(false);

    public async Task RejectAsync(RequestErrorMessage error)
    {
        onReject();
        await request.SendAsync(error.Write, endStream: true).ConfigureAwait(false);
    }
}
