namespace MoQT.NET;

/// <summary>Drafts 18, 22 and 23, section "Publishing Namespaces": the other side has tracks in a namespace, and waits for an answer to that.</summary>
/// <param name="name">The namespace, as the name of a track without a name.</param>
/// <param name="request">The request.</param>
/// <param name="draft">The session's draft.</param>
internal sealed class AnnounceRequest(TrackName name, RequestStream request, MoqtDraft draft)
{
    private readonly TaskCompletionSource<bool> _isLost = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public TrackName Namespace => name;

    /// <summary>Completes when it's over, because one of the sides has cancelled it, it was refused, or the session has ended.</summary>
    public Task Ended => request.Ended;

    /// <summary>Completes when nothing more can come, with whether that is because the connection was lost.</summary>
    public Task<bool> IsLost => _isLost.Task;

    /// <summary>Reads what the other side still says, which can only be that it's over.</summary>
    /// <param name="checkRequestId">Checks the ID of an update.</param>
    public async Task ReadAsync(Action<ulong> checkRequestId)
    {
        bool isLost = false;
        try
        {
            isLost = await request.WaitForEndAsync(checkRequestId, isPublisher: false).ConfigureAwait(false);
        }
        finally
        {
            _isLost.SetResult(isLost);
        }
    }

    public Task AcceptAsync() => request.SendAsync(writer => new RequestOkMessage(new()).Write(writer, draft, ParameterScope.PublishOk));

    public Task RejectAsync(RequestError error, string reason = "") => request.SendAsync(new RequestErrorMessage(error, reason).Write, endStream: true);
}
