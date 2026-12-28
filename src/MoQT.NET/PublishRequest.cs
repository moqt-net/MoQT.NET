namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "PUBLISH": the other side offers a track, and waits for one of the answers here.</summary>
internal sealed class PublishRequest(PublishMessage message, MoqtDraft draft, Func<Action<MessageWriter>, bool, Task<Subscription>> answer)
{
    public PublishMessage Message { get; } = message;

    /// <summary>Takes the track. What has arrived of it by now isn't lost.</summary>
    /// <param name="parameters">When the subscription expires and, in draft 18, which part of the track is wanted.</param>
    public async Task<Subscription> AcceptAsync(MessageParameters parameters)
    {
        Subscription subscription = await answer(
            writer => new RequestOkMessage(parameters).Write(writer, draft, ParameterScope.PublishOk), true).ConfigureAwait(false);
        subscription.Timeouts.Change(parameters);
        return subscription;
    }

    public async Task RejectAsync(RequestErrorMessage error) => await answer(error.Write, false).ConfigureAwait(false);
}
