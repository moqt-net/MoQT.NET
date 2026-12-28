using System.Diagnostics.CodeAnalysis;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Subscriptions": a track that the other side sends.</summary>
[SuppressMessage("Design", "CA1001", Justification = "A source without a timer has nothing to dispose of.")]
internal sealed class Subscription(RequestStream request, TrackName track, SubscribeOkMessage answer)
{
    private const ulong StateNotify = 0x22;

    private readonly Channel<SubgroupReader> _subgroups = Channel.CreateUnbounded<SubgroupReader>(); // The other side can only open so many.
    private readonly TaskCompletionSource<PublishDoneMessage?> _done = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _dropped = new();
    private ulong _received;
    private ulong? _expected;

    public TrackName Track { get; } = track;

    /// <summary>What the publisher said about the track, with the alias that its objects name it by.</summary>
    public SubscribeOkMessage Answer { get; } = answer;

    /// <summary>Completes when the publisher won't send anything new. Null if it didn't say why.</summary>
    public Task<PublishDoneMessage?> Done => _done.Task;

    /// <summary>Completes if the publisher asks for the subscription to be moved.</summary>
    public Task<GoawayMessage> Goaway => request.Goaway;

    /// <summary>Cancelled when the rest of the track isn't wanted or won't come, which stops all its streams.</summary>
    public CancellationToken Dropped => _dropped.Token;

    /// <summary>Waits for each part of the track that the other side sends, until there is no more.</summary>
    public IAsyncEnumerable<SubgroupReader> ReadSubgroupsAsync(CancellationToken cancellationToken) => _subgroups.Reader.ReadAllAsync(cancellationToken);

    /// <summary>Takes a stream of objects. Returns false if the subscription is over.</summary>
    public bool TryAdd(SubgroupReader subgroup)
    {
        lock (_subgroups)
        {
            bool isAdded = _subgroups.Writer.TryWrite(subgroup);
            _received++;
            EndIfComplete();
            return isAdded;
        }
    }

    /// <summary>Tells the publisher to stop, and stops the streams that are still open.</summary>
    public void Cancel()
    {
        request.Cancel();
        Drop();
    }

    /// <summary>Reads what the publisher says about the subscription until it ends, and then waits a while for streams that are late.</summary>
    public async Task RunAsync(MoqtDraft draft, TimeSpan limit)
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
            if (done is null)
            {
                Drop();
            }

            lock (_subgroups)
            {
                _expected = done?.StreamCount;
                EndIfComplete();
            }
        }

        // Section "PUBLISH_DONE": the number can be unknown or wrong, and streams that are later than this are dropped.
        await Task.Delay(limit).ConfigureAwait(false);
        _subgroups.Writer.TryComplete();
    }

    /// <summary>Forgets the track. Section "PUBLISH_DONE": the subscriber "SHOULD send STOP_SENDING on all streams related to the subscription".</summary>
    public void Drop()
    {
        _done.TrySetResult(null);
        _subgroups.Writer.TryComplete();
        while (_subgroups.Reader.TryRead(out _))
        {
            // The application doesn't have to see these.
        }

        _dropped.Cancel();
    }

    private void EndIfComplete()
    {
        if (_received >= _expected)
        {
            _subgroups.Writer.TryComplete();
        }
    }
}
