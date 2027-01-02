using System.Runtime.CompilerServices;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>
/// A track that the other side sends. Read its objects with <c>await foreach</c>, and dispose of it to stop it.
/// </summary>
/// <remarks>
/// It starts with the next object, which can be in the middle of a group, unless you ask for <see cref="TrackStart.CurrentGroup"/>.
/// Groups come one after another, in the order in which the publisher wrote their first objects. On a track that either side made <see cref="Delivery.Live"/>, a newer group can overtake another on the way.
/// Objects in datagrams come when they arrive, also in the middle of a group.
/// A publisher can split its groups into subgroups. Those with different numbers don't wait for each other, so the objects of a group can come in
/// another order than it wrote them in, and the last ones of a group after the first ones of the next. Within a <see cref="MoqtObject.Subgroup"/>, they're in order.
/// The loop ends when the publisher ends the track. If the subscription or the connection ends before that, it throws a <see cref="MoqtException"/>.
/// So does a group of which something is missing, and another loop goes on with the next group. On a live track, the same loop just does that.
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
    private readonly List<ObjectReader> _readers = []; // One for each subgroup number. They can still be waiting when a loop stops, and are there for the next loop then.
    private readonly HashSet<ulong> _inUse = []; // Their subgroup numbers.
    private ObjectReader? _spare; // Its memory is used again.
    private bool _canStartReader = true;
    private long _claimed; // How many bytes the objects have that are being read or wait to be taken.
    private bool _isReading;
    private bool? _readsSubgroups;
    private bool _isDisposed;

    internal SubscribedTrack(Subscription subscription)
    {
        _subscription = subscription;
        _onNews = () => _news.Writer.TryWrite(true);
        _datagrams = subscription.ReadDatagrams(_onNews);
        subscription.WatchSubgroups(() =>
        {
            Volatile.Write(ref _canStartReader, true);
            _onNews();
        });
    }

    /// <summary>The track's name.</summary>
    public TrackName Name => _subscription.Track;

    internal Subscription Subscription => _subscription;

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
            bool wasDatagram = false;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!(wasDatagram && FindNext() is not null) && _datagrams.TryRead(out ObjectDatagram datagram)) // They take turns, so that neither waits for ever.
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
                else if (FindNext() is { } reader)
                {
                    wasDatagram = false;
                    try
                    {
                        yield return reader.Object;
                    }
                    finally
                    {
                        Reset(reader);
                    }
                }
                else if (_readers.Count == 0 && _subscription.IsRead && _datagrams.Count == 0)
                {
                    break;
                }
                else
                {
                    _subscription.StartWaiting();
                    await _news.Reader.ReadAsync(CancellationToken.None).ConfigureAwait(false);
                    _subscription.StopWaiting();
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

    /// <summary>
    /// Returns the reader that has the next object from a stream. If several do, the one that's first in the track goes first.
    /// If none has, this returns null, and <see cref="_news"/> tells when to look again.
    /// </summary>
    private ObjectReader? FindNext()
    {
        ObjectReader? first = null;
        do
        {
            while (Interlocked.Exchange(ref _canStartReader, false))
            {
                StartReaders();
            }

            for (int i = _readers.Count - 1; i >= 0; i--)
            {
                ObjectReader reader = _readers[i];
                if (HasObject(reader) && (first is null || (reader.Object.Group, reader.Object.Id).CompareTo((first.Object.Group, first.Object.Id)) < 0))
                {
                    first = reader;
                }
            }
        }
        while (Volatile.Read(ref _canStartReader)); // One has ended, so the next stream with its number can start.

        return first;
    }

    /// <summary>Starts to read each stream that has no earlier one with the same subgroup number in its way.</summary>
    private void StartReaders()
    {
        while (_subscription.TryRead(_inUse, out SubgroupReader? subgroup))
        {
            ObjectReader reader = _spare ?? new(subgroup, _onNews);
            (reader.Subgroup, reader.Number, _spare) = (subgroup, subgroup.Subgroup, null);
            _inUse.Add(reader.Number);
            _readers.Add(reader);
        }
    }

    /// <summary>Goes on with a reader as far as that's possible without waiting.</summary>
    private bool HasObject(ObjectReader reader)
    {
        while (reader.Progress != ObjectProgress.Read)
        {
            if (!reader.IsReading)
            {
                if (reader.Progress == ObjectProgress.NoRoom && !TryClaim(reader))
                {
                    return false; // It goes on once another object has been taken, which is on this thread.
                }

                reader.Start(ReadObjectAsync(reader));
            }

            bool hasFailed = true;
            try
            {
                reader.Finish();
                hasFailed = false;
            }
            finally
            {
                if (hasFailed)
                {
                    Remove(reader);
                }
            }

            if (reader.IsReading)
            {
                return false;
            }

            if (reader.Progress == ObjectProgress.Ended)
            {
                Remove(reader);
                return false;
            }
        }

        return true;
    }

    private void Remove(ObjectReader reader)
    {
        _readers.Remove(reader);
        _inUse.Remove(reader.Number);
        _subscription.Finish(reader.Subgroup);
        Reset(reader);
        _spare = reader;
        _canStartReader = true;
    }

    /// <summary>Forgets a reader's object, whose memory can be used for the next one now.</summary>
    private void Reset(ObjectReader reader)
    {
        Interlocked.Add(ref _claimed, -reader.Claimed);
        reader.Reset(isOnlyOne: _readers.Count <= 1);
    }

    /// <summary>
    /// Makes sure that a publisher with many subgroups can't use much more memory than one with a single one:
    /// all the objects that are being read can only have <see cref="MoqtOptions.MaxObjectSize"/> bytes together.
    /// </summary>
    private bool TryClaim(ObjectReader reader)
    {
        int size = (int)reader.Subgroup.PayloadLength;
        if (Interlocked.Add(ref _claimed, size) > _subscription.MaxObjectSize)
        {
            Interlocked.Add(ref _claimed, -size);
            return false;
        }

        reader.Claimed = size;
        return true;
    }

    /// <summary>Waits for the next object of a stream.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<ObjectProgress> ReadObjectAsync(ObjectReader reader)
    {
        SubgroupReader subgroup = reader.Subgroup;
        try
        {
            if (reader.Progress != ObjectProgress.NoRoom) // Then it knows the object already, and has room for it now.
            {
                if (!await subgroup.ReadAsync().ConfigureAwait(false))
                {
                    return ObjectProgress.Ended;
                }

                if (subgroup.PayloadLength > (ulong)_subscription.MaxObjectSize)
                {
                    subgroup.Cancel();
                    throw new MoqtException($"An object has {subgroup.PayloadLength} bytes, which is too much.");
                }

                if (!TryClaim(reader))
                {
                    return ObjectProgress.NoRoom;
                }
            }

            reader.Object = new(subgroup.Group, subgroup.ObjectId, await ReadPayloadAsync(reader).ConfigureAwait(false)) { Subgroup = subgroup.Subgroup };
            return ObjectProgress.Read;
        }
        catch (QuicException e)
        {
            if (_isDisposed || _subscription.Timeouts.IsLive)
            {
                _subscription.Finish(subgroup, isComplete: false);
                return ObjectProgress.Ended;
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
    private static async ValueTask<ReadOnlyMemory<byte>> ReadPayloadAsync(ObjectReader reader)
    {
        int size = (int)reader.Subgroup.PayloadLength;
        int length = 0;
        while (length < size)
        {
            if (length == reader.Buffer.Length)
            {
                Array.Resize(ref reader.Buffer, (int)Math.Min(size, Math.Max(MinBufferSize, length * 2L)));
            }

            length += await reader.Subgroup.ReadPayloadAsync(reader.Buffer.AsMemory(length)).ConfigureAwait(false);
        }

        return reader.Buffer.AsMemory(0, size);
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
