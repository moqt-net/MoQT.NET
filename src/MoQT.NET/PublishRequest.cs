namespace MoQT.NET;

/// <summary>The other side offers a track, and waits until you accept or reject that. Only the first answer counts.</summary>
/// <remarks>
/// The track's first objects can arrive before the answer, and none of them are lost if you accept it.
/// If the other side has left by then, rejecting does nothing, and reading an accepted track throws. Drafts 18, 22 and 23, section "PUBLISH".
/// </remarks>
public sealed class PublishRequest
{
    private readonly MoqtDraft _draft;
    private readonly Func<Action<MessageWriter>, bool, Task<Subscription>> _answer;
    private bool _isAnswered;

    internal PublishRequest(PublishMessage message, MoqtDraft draft, Func<Action<MessageWriter>, bool, Task<Subscription>> answer) =>
        (Message, _draft, _answer) = (message, draft, answer);

    /// <summary>The track's name.</summary>
    public TrackName Track => Message.Track;

    internal PublishMessage Message { get; }

    /// <summary>Takes the track.</summary>
    /// <param name="delivery">What happens to the track's data when this side is slow. Without this, everything arrives.</param>
    /// <exception cref="InvalidOperationException">The offer has had an answer.</exception>
    public async Task<SubscribedTrack> AcceptAsync(Delivery? delivery = null)
    {
        MessageParameters wishes = (delivery ?? Delivery.Complete).ToParameters();
        if (_draft.HasWishesInPublishOk)
        {
            return new(await TakeAsync(wishes).ConfigureAwait(false));
        }

        Subscription subscription = await TakeAsync(new()).ConfigureAwait(false);
        bool isPaused = Message.Parameters.Forward == false;
        if (isPaused || delivery?.IsLive == true)
        {
            wishes.Forward = isPaused ? true : null;
            subscription.Timeouts.Change(wishes);
            _ = UpdateAsync(); // The application doesn't wait for the other side here.
        }

        return new(subscription);

        async Task UpdateAsync()
        {
            try
            {
                await subscription.UpdateAsync(wishes).ConfigureAwait(false);
            }
            catch (MoqtException) when (!subscription.Done.IsCompleted)
            {
                subscription.Cancel(); // The publisher should have ended it. Without that, the application would wait for objects that never come.
            }
            catch (MoqtException)
            {
                // It's over, and what has arrived can still be read.
            }
        }
    }

    /// <summary>Refuses the track.</summary>
    /// <param name="error">Why. <see cref="RequestError.Redirect"/> isn't possible here.</param>
    /// <param name="reason">Why, for people. It can be empty.</param>
    /// <exception cref="InvalidOperationException">The offer has had an answer.</exception>
    public async Task RejectAsync(RequestError error = RequestError.Uninterested, string reason = "")
    {
        ArgumentOutOfRangeException.ThrowIfEqual(error, RequestError.Redirect);
        ArgumentNullException.ThrowIfNull(reason);
        await AnswerAsync(new RequestErrorMessage(error, reason).Write, isAccepted: false).ConfigureAwait(false);
    }

    /// <summary>Takes the track.</summary>
    /// <param name="parameters">When the subscription expires and, in draft 18, which part of the track is wanted.</param>
    internal async Task<Subscription> TakeAsync(MessageParameters parameters)
    {
        Subscription subscription = await AnswerAsync(
            writer => new RequestOkMessage(parameters).Write(writer, _draft, ParameterScope.PublishOk), isAccepted: true).ConfigureAwait(false);
        subscription.Timeouts.Change(parameters);
        return subscription;
    }

    private Task<Subscription> AnswerAsync(Action<MessageWriter> write, bool isAccepted) =>
        Interlocked.Exchange(ref _isAnswered, true) ? throw new InvalidOperationException("The offer has had an answer.") : _answer(write, isAccepted);
}
