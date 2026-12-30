using System.Runtime.CompilerServices;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>
/// A track that the other side sends. Read its objects with <c>await foreach</c>, and dispose of it to stop it.
/// </summary>
/// <remarks>
/// It starts with the next object, which can be in the middle of a group. Groups come one after another, in the order in which the publisher
/// wrote their first objects. On a track that either side made <see cref="Delivery.Live"/>, a newer group can overtake another on the way.
/// Objects in datagrams come when they arrive, also in the middle of a group.
/// The loop ends when the publisher ends the track. If the subscription or the connection ends before that, it throws a <see cref="MoqtException"/>.
/// So does a group of which something is missing, but on a live track the loop just goes on with the next group.
/// It also does that when a newer group has waited for longer than the maximum age.
/// <para>
/// Read all the time, because what isn't read holds the publisher back.
/// With about 250 unread groups, or what <see cref="MoqtOptions.MaxInboundUnidirectionalStreams"/> allows, it can't send anything new in the whole session, also for other tracks.
/// The same happens if unread groups take up all of <see cref="MoqtOptions.MaxUnreadBytes"/>, which can be 16 large ones. If they all arrive at once,
/// the loop can be stuck in one group while the others take up its room. Then allow more there, or a smaller <see cref="MoqtOptions.StreamWindow"/>.
/// On a live track, old groups make room for new ones, so this only happens if there are that many within the maximum age.
/// </para>
/// </remarks>
public sealed class SubscribedTrack : IAsyncEnumerable<MoqtObject>, IAsyncDisposable
{
    private const int MinBufferSize = 4096;

    private readonly Subscription _subscription;
    private readonly ChannelReader<ObjectDatagram> _datagrams;
    private readonly Channel<bool> _news = Channel.CreateBounded<bool>(new BoundedChannelOptions(1) { FullMode = BoundedChannelFullMode.DropWrite });
    private readonly Action _onNews;
    private ConfiguredValueTaskAwaitable<MoqtObject?>.ConfiguredValueTaskAwaiter _next;
    private bool _hasNext; // It can still be waiting when a loop stops, and is there for the next loop then.
    private SubgroupReader? _group;
    private byte[] _buffer = [];
    private bool _isReading;
    private bool? _readsSubgroups;
    private bool _isDisposed;

    internal SubscribedTrack(Subscription subscription)
    {
        _subscription = subscription;
        _onNews = () => _news.Writer.TryWrite(true);
        _datagrams = subscription.ReadDatagrams(_onNews);
    }

    /// <summary>The track's name.</summary>
    public TrackName Name => _subscription.Track;

    /// <summary>Reads the objects, from where the last loop stopped. Only one loop can run at a time.</summary>
    /// <param name="cancellationToken">Stops the loop. Another one can go on after it.</param>
    /// <exception cref="MoqtException">
    /// The subscription has ended before the track, or something is missing. An object over <see cref="MoqtOptions.MaxObjectSize"/> counts as missing too.
    /// </exception>
    public async IAsyncEnumerator<MoqtObject> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        StartReading(subgroups: false);
        using CancellationTokenRegistration cancelling = cancellationToken.UnsafeRegister(static onNews => ((Action)onNews!)(), _onNews);
        try
        {
            bool hasGroups = true;
            bool wasDatagram = false;
            while (hasGroups || _datagrams.Count > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!(wasDatagram && HasNext()) && _datagrams.TryRead(out ObjectDatagram datagram)) // They take turns, so that neither waits for ever.
                {
                    wasDatagram = true;
                    try
                    {
                        if (datagram.Status == ObjectStatus.Normal)
                        {
                            yield return new(datagram.GroupId, datagram.ObjectId, datagram.Payload);
                        }
                    }
                    finally
                    {
                        _subscription.Return(datagram);
                    }
                }
                else if (HasNext())
                {
                    (_hasNext, wasDatagram) = (false, false);
                    if (_next.GetResult() is { } item)
                    {
                        yield return item;
                    }
                    else
                    {
                        hasGroups = false;
                    }
                }
                else
                {
                    await _news.Reader.ReadAsync(CancellationToken.None).ConfigureAwait(false);
                }
            }

            await ThrowIfBrokenAsync().ConfigureAwait(false);
        }
        finally
        {
            _isReading = false;
        }
    }

    /// <summary>
    /// Reads the track without having each object in memory as a whole, which suits large ones. It's the other way to read it, and a track can only be
    /// read in one of them. The objects in datagrams aren't here.
    /// </summary>
    /// <remarks>
    /// These come in the same order as in the other loop, and you can read several at once. Read each to its end or cancel it, because what's left
    /// of it holds the publisher back. If one can't be read to its end, only that reader throws, and this loop goes on.
    /// A publisher can send the oldest group first, and by default, a <see cref="PublishedTrack"/> does. While you leave more than
    /// <see cref="MoqtOptions.MaxUnreadBytesPerStream"/> of an older group unread, newer ones may not arrive then.
    /// </remarks>
    /// <param name="cancellationToken">Stops the loop, but not the readers that it has returned. Another loop can go on after it.</param>
    /// <exception cref="MoqtException">The subscription has ended before the track.</exception>
    public async IAsyncEnumerable<SubgroupReader> ReadSubgroupsAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        StartReading(subgroups: true);
        try
        {
            await foreach (SubgroupReader subgroup in _subscription.ReadSubgroupsAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return subgroup;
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

    private void StartReading(bool subgroups)
    {
        if (Interlocked.Exchange(ref _isReading, true))
        {
            throw new InvalidOperationException("Another loop is reading the track.");
        }

        if ((_readsSubgroups ??= subgroups) != subgroups)
        {
            _isReading = false;
            throw new InvalidOperationException("The track is being read in the other way.");
        }
    }

    /// <summary>Whether the next object from a stream is there. If not, <see cref="_news"/> tells when it is.</summary>
    private bool HasNext()
    {
        if (!_hasNext)
        {
            SetNext(ReadNextAsync());
        }

        return _next.IsCompleted;
    }

    private void SetNext(ValueTask<MoqtObject?> next)
    {
        _next = next.ConfigureAwait(false).GetAwaiter();
        _hasNext = true;
        if (!_next.IsCompleted)
        {
            _next.UnsafeOnCompleted(_onNews);
        }
    }

    /// <summary>Waits for the next object that comes in a stream. Returns null if there are no more.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<MoqtObject?> ReadNextAsync()
    {
        while ((_group ??= await _subscription.ReadSubgroupAsync(CancellationToken.None).ConfigureAwait(false)) is { } group)
        {
            if (await ReadObjectAsync(group).ConfigureAwait(false) is { } item)
            {
                return item;
            }

            _group = null;
        }

        return null;
    }

    /// <summary>Waits for the next object of a group. Returns null if there are no more.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<MoqtObject?> ReadObjectAsync(SubgroupReader group)
    {
        try
        {
            return await group.ReadAsync().ConfigureAwait(false)
                ? new(group.Group, group.ObjectId, await ReadPayloadAsync(group).ConfigureAwait(false))
                : null;
        }
        catch (QuicException e)
        {
            _group = null;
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
        if (group.PayloadLength > (ulong)_subscription.MaxObjectSize)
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
                Array.Resize(ref _buffer, (int)Math.Min(size, Math.Max(MinBufferSize, length * 2L)));
            }

            length += await group.ReadPayloadAsync(_buffer.AsMemory(length)).ConfigureAwait(false);
        }

        return _buffer.AsMemory(0, size);
    }

    /// <summary>Drafts 18, 22 and 23, section "PUBLISH_DONE": only TRACK_ENDED means that there is nothing more.</summary>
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
