using System.Runtime.CompilerServices;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>
/// A track that the other side sends. Read its objects with <c>await foreach</c>, and dispose of it to stop it.
/// </summary>
/// <remarks>
/// It starts with the next object, which can be in the middle of a group. Groups come one after another, in the order in which the publisher
/// wrote their first objects. On a track that either side made <see cref="Delivery.Live"/>, a newer group can overtake another on the way.
/// The loop ends when the publisher ends the track. If the subscription or the connection ends before that, it throws a <see cref="MoqtException"/>.
/// So does a group of which something is missing, but on a live track the loop just goes on with the next group.
/// It also does that when a newer group has waited for longer than the maximum age.
/// <para>
/// Read all the time, because what isn't read holds the publisher back.
/// With about 250 unread groups, it can't send anything new in the whole session, also for other tracks.
/// On a live track, old groups make room for new ones, so this only happens if there are that many within the maximum age.
/// </para>
/// </remarks>
public sealed class SubscribedTrack : IAsyncEnumerable<MoqtObject>, IAsyncDisposable
{
    private const int MaxObjectSize = 64 << 20; // A limit of this library, because an object is in memory as a whole. The drafts have none.
    private const int MinBufferSize = 4096;

    private readonly Subscription _subscription;
    private SubgroupReader? _group;
    private byte[] _buffer = [];
    private bool _isReading;
    private bool _isDisposed;

    internal SubscribedTrack(Subscription subscription) => _subscription = subscription;

    /// <summary>The track's name.</summary>
    public TrackName Name => _subscription.Track;

    /// <summary>Reads the objects, from where the last loop stopped. Only one loop can run at a time.</summary>
    /// <param name="cancellationToken">Stops the loop. If it's waiting for the rest of a group then, that isn't read any more.</param>
    /// <exception cref="MoqtException">
    /// The subscription has ended before the track, or something is missing. An object over 64 MiB counts as missing too.
    /// </exception>
    public async IAsyncEnumerator<MoqtObject> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        if (Interlocked.Exchange(ref _isReading, true))
        {
            throw new InvalidOperationException("Another loop is reading the track.");
        }

        try
        {
            while ((_group ??= await _subscription.ReadSubgroupAsync(cancellationToken).ConfigureAwait(false)) is { } group)
            {
                if (await ReadObjectAsync(group, cancellationToken).ConfigureAwait(false) is { } item)
                {
                    yield return item;
                }
                else
                {
                    _group = null;
                }
            }

            await ThrowIfBrokenAsync().ConfigureAwait(false);
        }
        finally
        {
            _isReading = false;
        }
    }

    /// <summary>Ends the subscription. What hasn't been read is dropped, and a loop that still runs ends.</summary>
    public async ValueTask DisposeAsync()
    {
        _isDisposed = true;
        _subscription.Cancel();
        await _subscription.Done.ConfigureAwait(false);
    }

    /// <summary>Waits for the next object of a group. Returns null if there are no more.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<MoqtObject?> ReadObjectAsync(SubgroupReader group, CancellationToken cancellationToken)
    {
        using CancellationTokenRegistration giveUp = cancellationToken.UnsafeRegister(static group => ((SubgroupReader)group!).Cancel(), group);
        try
        {
            while (await group.ReadAsync().ConfigureAwait(false))
            {
                if (group.Status == ObjectStatus.Normal)
                {
                    return new(group.Header.GroupId, group.ObjectId, await ReadPayloadAsync(group).ConfigureAwait(false));
                }
            }

            return null;
        }
        catch (QuicException e)
        {
            _group = null;
            cancellationToken.ThrowIfCancellationRequested();
            if (_isDisposed || _subscription.Timeouts.IsLive)
            {
                return null;
            }

            if (_subscription.Done.IsCompleted)
            {
                await ThrowIfBrokenAsync().ConfigureAwait(false); // Which says more than the end of one stream.
            }

            throw new MoqtException("The rest of a group is missing.", e.ErrorCode, e);
        }
    }

    /// <summary>Makes room only for bytes that arrive, because the length can be wrong.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<ReadOnlyMemory<byte>> ReadPayloadAsync(SubgroupReader group)
    {
        if (group.PayloadLength > MaxObjectSize)
        {
            group.Cancel();
            _group = null;
            throw new MoqtException($"An object has {group.PayloadLength} bytes, which is too much.");
        }

        int size = (int)group.PayloadLength;
        int length = 0;
        while (length < size)
        {
            if (length == _buffer.Length)
            {
                Array.Resize(ref _buffer, Math.Min(size, Math.Max(MinBufferSize, length * 2)));
            }

            length += await group.ReadPayloadAsync(_buffer.AsMemory(length)).ConfigureAwait(false);
        }

        return _buffer.AsMemory(0, size);
    }

    /// <summary>Drafts 18 and 22, section "PUBLISH_DONE": only TRACK_ENDED means that there is nothing more.</summary>
    private async Task ThrowIfBrokenAsync()
    {
        PublishDoneMessage? done = await _subscription.Done.ConfigureAwait(false);
        if (done?.Status != PublishDoneStatus.TrackEnded && !_isDisposed)
        {
            throw done is null
                ? new MoqtException("The subscription ended without a reason, or its connection did.", _subscription.Error?.ErrorCode, _subscription.Error)
                : new MoqtException($"The publisher ended the subscription with the code 0x{(ulong)done.Status:x}: {done.Reason}", (ulong)done.Status);
        }
    }
}
