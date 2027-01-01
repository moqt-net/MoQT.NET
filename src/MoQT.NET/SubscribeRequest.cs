namespace MoQT.NET;

/// <summary>The other side asks for a track, and waits until you accept or reject that. Only the first answer counts.</summary>
/// <remarks>If whoever asked has left by then, both do nothing. Drafts 18, 22 and 23, section "SUBSCRIBE".</remarks>
public sealed class SubscribeRequest
{
    private readonly RequestStream _request;
    private readonly Func<MessageParameters, byte[], PublishedTrack?, Task<Publication>> _accept;
    private readonly Action _onReject;
    private bool _isAnswered;

    internal SubscribeRequest(SubscribeMessage message, RequestStream request, Func<MessageParameters, byte[], PublishedTrack?, Task<Publication>> accept, Action onReject) =>
        (Message, _request, _accept, _onReject) = (message, request, accept, onReject);

    /// <summary>The track's name.</summary>
    public TrackName Track => Message.Track;

    internal SubscribeMessage Message { get; }

    /// <summary>Sends a track to whoever asked, from its next object on.</summary>
    /// <param name="track">The track. Any number of requests can get the same one.</param>
    /// <exception cref="ObjectDisposedException">The track is over. The request can still be rejected.</exception>
    /// <exception cref="InvalidOperationException">The request has had an answer.</exception>
    public async Task AcceptAsync(PublishedTrack track)
    {
        ArgumentNullException.ThrowIfNull(track);
        await track.AddSubscriberAsync((largest, properties, _) => AcceptAsync(new() { LargestObject = largest }, properties, track)).ConfigureAwait(false);
    }

    /// <summary>Refuses to send the track.</summary>
    /// <param name="error">Why. <see cref="RequestError.Redirect"/> isn't possible here.</param>
    /// <param name="reason">Why, for people. It can be empty.</param>
    /// <exception cref="InvalidOperationException">The request has had an answer.</exception>
    public async Task RejectAsync(RequestError error, string reason = "")
    {
        ArgumentOutOfRangeException.ThrowIfEqual(error, RequestError.Redirect);
        ArgumentNullException.ThrowIfNull(reason);
        StartAnswering();
        _onReject();
        await _request.SendAsync(new RequestErrorMessage(error, reason).Write, endStream: true).ConfigureAwait(false);
    }

    /// <summary>Agrees to send the track.</summary>
    /// <param name="parameters">When the subscription expires, and the largest object that the track has had.</param>
    /// <param name="properties">The track's own properties, as keys and values.</param>
    /// <param name="track">What may have older objects of the track.</param>
    internal async Task<Publication> AcceptAsync(MessageParameters parameters, byte[] properties, PublishedTrack? track = null)
    {
        StartAnswering();
        return await _accept(parameters, properties, track).ConfigureAwait(false);
    }

    private void StartAnswering()
    {
        if (Interlocked.Exchange(ref _isAnswered, true))
        {
            throw new InvalidOperationException("The request has had an answer.");
        }
    }
}
