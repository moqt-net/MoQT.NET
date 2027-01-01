namespace MoQT.NET;

/// <summary>Drafts 18, 22 and 23, section "Subscribing to Namespaces": tells the other side which namespaces there are, until it cancels.</summary>
/// <param name="request">The request.</param>
/// <param name="prefix">What the namespaces start with.</param>
/// <param name="namespaces">The list.</param>
/// <param name="isVisible">Whether the other side can know about one. Null if it can see the whole list.</param>
/// <param name="draft">The session's draft.</param>
internal sealed class NamespaceSubscription(
    RequestStream request, TrackName prefix, PublishedNamespaces namespaces, Func<TrackName, bool>? isVisible, MoqtDraft draft)
{
    public async Task RunAsync(Action<ulong> checkRequestId)
    {
        Task telling = TellAsync();
        await request.WaitForEndAsync(checkRequestId, isPublisher: true).ConfigureAwait(false);
        await telling.ConfigureAwait(false);
    }

    /// <summary>Sends what has changed since the last time, all at once. So nothing piles up here for a side that reads slowly.</summary>
    private async Task TellAsync()
    {
        await request.SendAsync(writer => new RequestOkMessage(new()).Write(writer, draft, ParameterScope.PublishOk)).ConfigureAwait(false);
        HashSet<TrackName> told = [];
        while (!request.Ended.IsCompleted)
        {
            (HashSet<TrackName> names, Task changed) = namespaces.Find(prefix);
            names.RemoveWhere(name => isVisible?.Invoke(name) == false);
            if (!names.SetEquals(told))
            {
                HashSet<TrackName> before = told;
                await request.SendAsync(writer =>
                {
                    Write(writer, NamespaceSearch.NamespaceDoneType, before.Except(names));
                    Write(writer, NamespaceSearch.NamespaceType, names.Except(before));
                }).ConfigureAwait(false);
                told = names;
            }

            await Task.WhenAny(changed, request.Ended).ConfigureAwait(false);
        }
    }

    private void Write(MessageWriter writer, ulong type, IEnumerable<TrackName> names)
    {
        foreach (TrackName name in names)
        {
            writer.Begin(type);
            name.WriteNamespace(writer, prefix);
            if (type == NamespaceSearch.NamespaceType && draft.HasParametersInNamespace)
            {
                writer.WriteNumber(0);
            }

            writer.End();
        }
    }
}
