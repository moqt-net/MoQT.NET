using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Drafts 18, 22 and 23, section "Subscribing to Namespaces": tells the other side which namespaces there are, until it cancels.</summary>
internal sealed class NamespaceSubscription(RequestStream request, TrackName prefix, PublishedNamespaces namespaces, MoqtDraft draft)
{
    private const ulong NamespaceType = 0x8;
    private const ulong NamespaceDoneType = 0xE;

    public TrackName Prefix => prefix;

    public async Task RunAsync(Action<ulong> checkRequestId)
    {
        Task telling = TellAsync();
        try
        {
            if (await request.ReadAsync().ConfigureAwait(false) is ({ } type, var body))
            {
                checkRequestId(type == RequestUpdateMessage.Type ? new MessageReader(body.Span).ReadNumber() : throw RequestStream.Unexpected(type, isPublisher: true));

                // Section "REQUEST_UPDATE": after an update that fails, the stream has to be closed.
                await request.SendAsync(new RequestErrorMessage(RequestError.NotSupported, "Ask again for another prefix.").Write, endStream: true).ConfigureAwait(false);
            }
            else if (draft.EndCancelsNamespaceRequest)
            {
                request.Cancel();
            }
        }
        catch (QuicException)
        {
            request.Cancel();
        }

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
            if (!names.SetEquals(told))
            {
                HashSet<TrackName> before = told;
                await request.SendAsync(writer =>
                {
                    Write(writer, NamespaceDoneType, before.Except(names));
                    Write(writer, NamespaceType, names.Except(before));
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
            if (type == NamespaceType && draft.HasParametersInNamespace)
            {
                writer.WriteNumber(0);
            }

            writer.End();
        }
    }
}
