using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Subscriptions": a track that the other side sends.</summary>
internal sealed class Subscription(RequestStream request, TrackName track, SubscribeOkMessage answer)
{
    private const ulong StateNotify = 0x22;

    private readonly Channel<SubgroupReader> _subgroups = Channel.CreateUnbounded<SubgroupReader>(); // The other side can only open so many.
    private readonly TaskCompletionSource<PublishDoneMessage?> _done = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public TrackName Track { get; } = track;

    /// <summary>What the publisher said about the track, with the alias that its objects name it by.</summary>
    public SubscribeOkMessage Answer { get; } = answer;

    /// <summary>Completes when the publisher won't send anything new. Null if it didn't say why.</summary>
    public Task<PublishDoneMessage?> Done => _done.Task;

    /// <summary>Waits for each part of the track that the other side sends, until there is no more.</summary>
    public IAsyncEnumerable<SubgroupReader> ReadSubgroupsAsync(CancellationToken cancellationToken) => _subgroups.Reader.ReadAllAsync(cancellationToken);

    /// <summary>Takes a stream of objects. Returns false if the subscription is over.</summary>
    public bool TryAdd(SubgroupReader subgroup) => _subgroups.Writer.TryWrite(subgroup);

    /// <summary>Tells the publisher to stop.</summary>
    public void Cancel() => request.Cancel();

    /// <summary>Reads what the publisher says about the subscription until it ends.</summary>
    public async Task RunAsync(MoqtDraft draft)
    {
        PublishDoneMessage? done = null;
        try
        {
            (ulong? type, ReadOnlyMemory<byte> body) = await request.ReadAsync().ConfigureAwait(false);
            while (type == StateNotify && draft != MoqtDraft.Draft18)
            {
                // Section "PUBLISH_STATE_NOTIFY": "no action is required by the recipient".
                (type, body) = await request.ReadAsync().ConfigureAwait(false);
            }

            if (type is not null)
            {
                done = type == PublishDoneMessage.Type ? PublishDoneMessage.Read(body.Span) : throw RequestStream.Unexpected(type);
            }

            await request.SendAsync(endStream: true).ConfigureAwait(false);
        }
        catch (QuicException)
        {
            // Either side cancelled it, or the connection has ended.
        }
        finally
        {
            _done.TrySetResult(done);
            _subgroups.Writer.TryComplete();
            while (done is null && _subgroups.Reader.TryRead(out SubgroupReader? unwanted))
            {
                unwanted.Cancel();
            }
        }
    }
}
