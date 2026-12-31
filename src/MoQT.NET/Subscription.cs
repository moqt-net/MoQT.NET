using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Subscriptions": a track that the other side sends.</summary>
[SuppressMessage("Design", "CA1001", Justification = "A source or a timer that isn't set and a semaphore without a wait handle have nothing to dispose of.")]
internal sealed class Subscription(
    RequestStream request, TrackName track, SubscribeOkMessage answer, MoqtDraft draft, Func<ulong> nextRequestId, MessageParameters wishes, DatagramPool pool, MoqtOptions options)
{
    private const int MaxUnreadDatagrams = 16; // Until the application starts to read them, which it may never do.

    private readonly Channel<SubgroupReader> _subgroups = Channel.CreateBounded<SubgroupReader>(options.MaxWaitingStreams);
    private readonly Channel<ObjectDatagram> _datagrams = Channel.CreateBounded<ObjectDatagram>(
        new BoundedChannelOptions(options.MaxWaitingDatagrams) { FullMode = BoundedChannelFullMode.DropOldest }, itemDropped: datagram => pool.Return(datagram.Payload));
    private readonly TaskCompletionSource<PublishDoneMessage?> _done = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _allEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _dropped = new();
    private readonly SemaphoreSlim _updating = new(1); // Section "MAX_REQUEST_UPDATES": every publisher allows at least one at a time.
    private ITimer? _skipping;
    private SubgroupReader? _current;
    private TaskCompletionSource<MessageParameters>? _update;
    private bool _readsDatagrams;
    private Action? _onDatagram;
    private ulong _received;
    private ulong _ended;
    private ulong? _expected;
    private ITimer? _idle; // Live tracks only: refuses the streams of a track the application has stopped reading, so it can't hold up the session's others.
    private bool _reading; // A read is waiting for the next group: the track isn't being left unread, so it's never refused.
    private long? _idleSince; // When unread groups began waiting with no reader; null while the application is keeping up.
    private ulong? _readObjectId;
    private bool _refusing;

    public TrackName Track { get; } = track;

    /// <summary>The largest object that the application takes.</summary>
    public int MaxObjectSize => options.MaxObjectSize;

    /// <summary>What the publisher said about the track, with the alias that its objects name it by.</summary>
    public SubscribeOkMessage Answer { get; } = answer;

    /// <summary>How long the track's data can wait before the publisher gives it up, if it's live.</summary>
    public DeliveryTimeouts Timeouts { get; } = new(answer.Properties, wishes);

    /// <summary>Completes when the publisher won't send anything new. Null if it didn't say why.</summary>
    public Task<PublishDoneMessage?> Done => _done.Task;

    /// <summary>What ended the subscription, if there was no message for it.</summary>
    public QuicException? Error { get; private set; }

    /// <summary>Completes if the publisher asks for the subscription to be moved.</summary>
    public Task<GoawayMessage> Goaway => request.Goaway;

    /// <summary>Cancelled when the rest of the track isn't wanted or won't come, which stops all its streams.</summary>
    public CancellationToken Dropped => _dropped.Token;

    /// <summary>Whether it takes no more streams of objects.</summary>
    public bool IsComplete { get; private set; }

    /// <summary>How many streams and datagrams wait to be read.</summary>
    public (int Subgroups, int Datagrams) Unread => (_subgroups.Reader.Count, _datagrams.Reader.Count);

    /// <summary>Waits for each part of the track that the other side sends, until there is no more.</summary>
    public async IAsyncEnumerable<SubgroupReader> ReadSubgroupsAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        while (await ReadSubgroupAsync(cancellationToken).ConfigureAwait(false) is { } subgroup)
        {
            yield return subgroup;
        }
    }

    /// <summary>
    /// Waits for the next of these parts. Returns null if there are no more.
    /// On a live track, its stream is stopped when a newer group has waited for too long.
    /// </summary>
    public async ValueTask<SubgroupReader?> ReadSubgroupAsync(CancellationToken cancellationToken)
    {
        lock (_subgroups)
        {
            _reading = true; // A reader is waiting, so this track isn't being left unread and mustn't be refused.
            _refusing = false; // The application is reading again, so take new streams of this track once more.
        }

        try
        {
            while (await _subgroups.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
            {
                lock (_subgroups)
                {
                    if (_subgroups.Reader.TryRead(out SubgroupReader? next))
                    {
                        _current = Timeouts.IsLive ? next : null;
                        (_readObjectId, _idleSince) = (null, null); // A group was taken, so the unread-backlog clock resets.
                        if (!SkipCurrentIfOld())
                        {
                            return next;
                        }
                    }
                }
            }

            return null;
        }
        finally
        {
            lock (_subgroups)
            {
                _reading = false;
            }
        }
    }

    /// <summary>
    /// Starts to read the objects that the other side sends in datagrams. If too many wait, the oldest are dropped.
    /// Each one has to be given back with <see cref="Return"/>, so that its memory is used again.
    /// </summary>
    /// <param name="onAdded">Called when there is another one.</param>
    public ChannelReader<ObjectDatagram> ReadDatagrams(Action? onAdded = null)
    {
        (_readsDatagrams, _onDatagram) = (true, onAdded);
        return _datagrams.Reader;
    }

    public void Return(ObjectDatagram datagram) => pool.Return(datagram.Payload);

    /// <summary>Takes an object that came in a datagram. Returns false if it isn't wanted any more, or if it shows that the track is malformed.</summary>
    public bool TryAdd(ObjectDatagram datagram)
    {
        try
        {
            new MessageReader(datagram.Properties.Span, SessionError.MalformedObject).SkipProperties(onObject: true);
        }
        catch (MalformedTrackException)
        {
            Cancel(); // Sections "Mandatory Track Properties" and "Track and Object Properties": an object can't have these.
            return false;
        }

        if (!_readsDatagrams && _datagrams.Reader.Count >= MaxUnreadDatagrams && _datagrams.Reader.TryRead(out ObjectDatagram oldest))
        {
            pool.Return(oldest.Payload);
        }

        bool isAdded = _datagrams.Writer.TryWrite(datagram);
        _onDatagram?.Invoke();
        return isAdded;
    }

    /// <summary>Takes a stream of objects. Returns false if the subscription is over or too many streams wait already.</summary>
    public bool TryAdd(SubgroupReader subgroup)
    {
        lock (_subgroups)
        {
            while (Timeouts.IsLive && _subgroups.Reader.TryPeek(out SubgroupReader? oldest) && oldest.Header.GroupId < subgroup.Header.GroupId
                && options.Time.GetElapsedTime(oldest.Since) > Timeouts.ForDatagram() && _subgroups.Reader.TryRead(out _))
            {
                oldest.Cancel(); // An application that doesn't read would hold up the session's other tracks otherwise.
            }

            if (_refusing)
            {
                subgroup.Cancel(); // The application isn't reading this live track, so its streams don't get to hold up the others.
                _received++;
                _ = CountAsync(subgroup.Ended);
                EndIfComplete();
                return false;
            }

            bool isAdded = _subgroups.Writer.TryWrite(subgroup);
            _received++;
            _ = CountAsync(subgroup.Ended);
            if (Timeouts.IsLive && !_reading && _idleSince is null) // A backlog begins with no reader waiting: start the unread clock from here.
            {
                _idleSince = options.Time.GetTimestamp();
            }

            SkipCurrentIfOld();
            ArmIdle();
            EndIfComplete();
            return isAdded;
        }
    }

    /// <summary>Sets the timer that refuses a live track's streams once the application has stopped reading it. The lock protects this.</summary>
    private void ArmIdle()
    {
        if (!Timeouts.IsLive || _refusing || _reading || _idleSince is not { } since) // No backlog, or a reader is waiting, so there's nothing to refuse.
        {
            return;
        }

        _idle ??= options.Time.CreateTimer(static self => ((Subscription)self!).CheckIdle(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        TimeSpan left = IdleThreshold() - options.Time.GetElapsedTime(since);
        _idle.Change(left > TimeSpan.Zero ? left + TimeSpan.FromMilliseconds(1) : TimeSpan.FromMilliseconds(1), Timeout.InfiniteTimeSpan);
    }

    /// <summary>Refuses the streams of a live track that the application has stopped reading while newer ones wait, until it reads again.</summary>
    private void CheckIdle()
    {
        lock (_subgroups)
        {
            if (!Timeouts.IsLive || _refusing || _reading) // A reader is waiting, so the track isn't being left unread.
            {
                return;
            }

            if (_current is { ObjectId: var id } && id != (_readObjectId ?? ulong.MaxValue)) // The application is still taking objects of the group it's reading.
            {
                (_readObjectId, _idleSince) = (id, null);
                return;
            }

            if (_subgroups.Reader.Count == 0) // Nothing waits, so the application is keeping up.
            {
                _idleSince = null;
                return;
            }

            if (_idleSince is not { } since || options.Time.GetElapsedTime(since) < IdleThreshold())
            {
                _idleSince ??= options.Time.GetTimestamp();
                ArmIdle();
                return;
            }

            _refusing = true;
            _idleSince = null;
            _current?.Cancel();
            while (_subgroups.Reader.TryRead(out SubgroupReader? waiting))
            {
                waiting.Cancel();
            }
        }
    }

    /// <summary>How long a live track's streams may keep arriving unread before they're refused: never sooner than the data goes stale.</summary>
    private TimeSpan IdleThreshold()
    {
        TimeSpan age = Timeouts.ForDatagram();
        return age > options.UnreadTrackTimeout ? age : options.UnreadTrackTimeout;
    }

    /// <summary>
    /// Changes how the track is sent, for example pausing it with FORWARD. Drafts 18 and 22, section "REQUEST_UPDATE".
    /// Fails with a <see cref="RequestException"/> if the publisher says no, which also ends the subscription.
    /// </summary>
    /// <param name="changes">What isn't in here stays as it is.</param>
    /// <returns>What the publisher said about the track, like its largest object.</returns>
    public async Task<MessageParameters> UpdateAsync(MessageParameters changes)
    {
        await _updating.WaitAsync().ConfigureAwait(false);
        try
        {
            TaskCompletionSource<MessageParameters> update = _update = new(TaskCreationOptions.RunContinuationsAsynchronously);
            await request.SendAsync(writer => new RequestUpdateMessage(nextRequestId(), changes).Write(writer, draft)).ConfigureAwait(false);
            await Task.WhenAny(update.Task, Done).ConfigureAwait(false);
            MessageParameters result = update.Task.IsCompleted
                ? await update.Task.ConfigureAwait(false)
                : throw new RequestException(new(RequestError.InternalError, "The subscription has ended."));
            Timeouts.Change(changes);
            return result;
        }
        finally
        {
            _update = null;
            _updating.Release();
        }
    }

    /// <summary>Tells the publisher to stop, and stops the streams that are still open.</summary>
    public void Cancel()
    {
        request.Cancel();
        Drop();
    }

    /// <summary>Reads what the publisher says about the subscription until it ends, and then waits a while for streams that are late. What has arrived can still be read.</summary>
    /// <param name="checkRequestId">Only there if the publisher offered the track, because then it can send a REQUEST_UPDATE too.</param>
    /// <param name="noMoreStreams">Completes when the connection has ended and all its streams have been handed on.</param>
    public async Task RunAsync(Action<ulong>? checkRequestId, Task noMoreStreams)
    {
        PublishDoneMessage? done = null;
        try
        {
            while (done is null && await request.ReadAsync().ConfigureAwait(false) is ({ } type, var body))
            {
                switch (type)
                {
                    case PublishDoneMessage.Type:
                        done = PublishDoneMessage.Read(body.Span);
                        break;
                    case RequestOkMessage.Type or RequestErrorMessage.Type:
                        FinishUpdate(type, body.Span);
                        break;
                    case RequestUpdateMessage.Type when checkRequestId is not null:
                        var change = RequestUpdateMessage.Read(body.Span, draft);
                        checkRequestId(change.RequestId);
                        await AnswerAsync(change).ConfigureAwait(false);
                        break;
                    case RequestStream.PublishStateNotify when draft != MoqtDraft.Draft18:
                        break; // Section "PUBLISH_STATE_NOTIFY": "no action is required by the recipient".
                    default:
                        throw RequestStream.Unexpected(type);
                }
            }

            if (done is null)
            {
                await request.SendAsync(endStream: true).ConfigureAwait(false);
            }
        }
        catch (QuicException e)
        {
            Error = e; // One of the sides cancelled it, or the connection has ended.
        }
        catch
        {
            Drop(); // The publisher broke a rule, which closes the session.
            throw;
        }
        finally
        {
            _done.TrySetResult(done);
            lock (_subgroups)
            {
                _expected = done?.StreamCount;
                EndIfComplete();
            }
        }

        // Section "PUBLISH_DONE": the number can be unknown or wrong, and streams that are later than this are dropped.
        IEnumerable<TimeSpan> limits = done is null || Dropped.IsCancellationRequested ? [] : [Timeouts.ForObject(), Timeouts.ForSubgroup()];
        TimeSpan limit = limits.Append(options.ReorderingTimeout).Max();
        _ = EndRequestAsync();
        await Task.WhenAny(Task.Delay(limit < options.DrainTimeout ? limit : options.DrainTimeout, options.Time), noMoreStreams).ConfigureAwait(false);
        lock (_subgroups)
        {
            _expected = _received;
            EndIfComplete();
        }

        End();
    }

    /// <summary>Forgets the track. Section "PUBLISH_DONE": the subscriber "SHOULD send STOP_SENDING on all streams related to the subscription".</summary>
    public void Drop()
    {
        _done.TrySetResult(null);
        End();
        while (_subgroups.Reader.TryRead(out _))
        {
            // The application doesn't have to see these.
        }

        while (_datagrams.Reader.TryRead(out ObjectDatagram datagram))
        {
            pool.Return(datagram.Payload);
        }

        _dropped.Cancel();
    }

    /// <summary>Agrees to what the publisher changes about its offer. None of it matters to this side.</summary>
    private async Task AnswerAsync(RequestUpdateMessage change)
    {
        try
        {
            change.Parameters.ThrowIfUnsupported();
            await request.SendAsync(writer => new RequestOkMessage(new()).Write(writer, draft, ParameterScope.SubscriptionUpdateOk)).ConfigureAwait(false);
        }
        catch (RequestException e)
        {
            await request.SendAsync(e.Answer.Write).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Draft 22, section "Graceful Request Stream Closure". This tells the publisher that it can close the connection, so it has to wait for the end of each stream:
    /// MsQuic acknowledges an end that comes without any bytes, but only tells of it once enough of the bytes before it have been read.
    /// </summary>
    private async Task EndRequestAsync()
    {
        await _allEnded.Task.ConfigureAwait(false);
        await request.SendAsync(endStream: true).ConfigureAwait(false);
    }

    private async Task CountAsync(Task ended)
    {
        await ended.ConfigureAwait(false);
        lock (_subgroups)
        {
            _ended++;
            EndIfComplete();
        }
    }

    private void FinishUpdate(ulong type, ReadOnlySpan<byte> body)
    {
        TaskCompletionSource<MessageParameters> update = Interlocked.Exchange(ref _update, null) ?? throw RequestStream.Unexpected(type);
        if (type == RequestOkMessage.Type)
        {
            update.SetResult(RequestOkMessage.Read(body, draft, ParameterScope.SubscriptionUpdateOk).Parameters);
        }
        else
        {
            update.SetException(new RequestException(RequestErrorMessage.Read(body, request.IsServer, draft)));
        }
    }

    /// <summary>Stops the group that is being read if a newer one has waited for too long. If it isn't that long yet, this looks again later.</summary>
    private bool SkipCurrentIfOld()
    {
        if (!Timeouts.IsLive || !_subgroups.Reader.TryPeek(out SubgroupReader? next) || !(next.Header.GroupId > _current?.Header.GroupId))
        {
            return false;
        }

        TimeSpan left = Timeouts.ForDatagram() - options.Time.GetElapsedTime(next.Since);
        if (left > TimeSpan.Zero)
        {
            _skipping ??= options.Time.CreateTimer(static self => ((Subscription)self!).LookAgain(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            _skipping.Change(left + TimeSpan.FromMilliseconds(1), Timeout.InfiniteTimeSpan);
            return false;
        }

        _current.Cancel();
        return true;
    }

    private void LookAgain()
    {
        lock (_subgroups)
        {
            SkipCurrentIfOld();
        }
    }

    private void End()
    {
        Complete();
        _datagrams.Writer.TryComplete();
    }

    private void Complete()
    {
        IsComplete = true;
        _subgroups.Writer.TryComplete();
    }

    private void EndIfComplete()
    {
        if (_received >= _expected)
        {
            Complete();
        }

        if (_ended >= _expected)
        {
            _allEnded.TrySetResult();
        }
    }
}
