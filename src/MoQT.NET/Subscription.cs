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

    private readonly Lock _lock = new();
    private readonly List<SubgroupReader> _waiting = []; // In the order in which they came. The lock protects this and what's about reading.
    private readonly List<SubgroupReader> _current = []; // Those of a live track that are being read.
    private readonly Channel<ObjectDatagram> _datagrams = Channel.CreateBounded<ObjectDatagram>(
        new BoundedChannelOptions(options.MaxWaitingDatagrams) { FullMode = BoundedChannelFullMode.DropOldest }, itemDropped: datagram => pool.Return(datagram.Payload));
    private readonly TaskCompletionSource<PublishDoneMessage?> _done = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _allEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _dropped = new();
    private readonly SemaphoreSlim _updating = new(1); // Section "MAX_REQUEST_UPDATES": every publisher allows at least one at a time.
    private ITimer? _skipping;
    private ulong? _joined; // The group whose older objects come before everything else, until all of them have been read.
    private SubgroupReader? _missed; // They, once they're there.
    private TaskCompletionSource<SubgroupReader?>? _missedApart;
    private bool _readsMissed;
    private ulong? _skipped; // This group and those before it aren't wanted, because their beginning is missing.
    private TaskCompletionSource? _news;
    private Action? _onSubgroup;
    private TaskCompletionSource<MessageParameters>? _update;
    private bool _readsDatagrams;
    private Action? _onDatagram;
    private ulong _received;
    private ulong _ended;
    private ulong? _expected;
    private ITimer? _idle; // Live tracks only: refuses the streams of a track the application has stopped reading, so it can't hold up the session's others.
    private bool _reading; // A reader is waiting: the track isn't being left unread, so it's never refused.
    private long? _idleSince; // When unread groups began waiting with no reader; null while the application is keeping up.
    private ulong? _progress;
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

    /// <summary>Whether it was cancelled because the publisher broke a rule of the track.</summary>
    public bool IsMalformed { get; set; }

    /// <summary>Whether it takes no more streams of objects.</summary>
    public bool IsComplete { get; private set; }

    /// <summary>How many streams and datagrams wait to be read.</summary>
    public (int Subgroups, int Datagrams) Unread
    {
        get
        {
            lock (_lock)
            {
                return (_waiting.Count, _datagrams.Reader.Count);
            }
        }
    }

    /// <summary>
    /// For a relay, the older objects don't come from <see cref="ReadSubgroupsAsync"/>, and nothing has to wait for them. This completes when they're there,
    /// or with null if the publisher doesn't have them. It's null if there aren't any.
    /// </summary>
    public Task<SubgroupReader?>? Missed => _missedApart?.Task;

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
        StartWaiting();
        try
        {
            while (true)
            {
                Task news;
                lock (_lock)
                {
                    if (TakeMissed() is { } missed)
                    {
                        EndMissed(isComplete: true); // The application can read the others at the same time.
                        return missed;
                    }

                    while (_joined is null && _waiting.Count > 0)
                    {
                        _current.Clear(); // The application can go on with the ones before, but they aren't in the way of the next ones.
                        if (Take(0) is { } next)
                        {
                            return next;
                        }
                    }

                    if (IsComplete && _joined is null)
                    {
                        return null;
                    }

                    news = (_news ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
                }

                await news.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            StopWaiting();
        }
    }

    /// <summary>Has <paramref name="onAdded"/> called when there is another part to <see cref="TryRead"/>, or when there won't be any more.</summary>
    public void WatchSubgroups(Action onAdded)
    {
        lock (_lock)
        {
            _onSubgroup = onAdded;
        }
    }

    /// <summary>Takes the first part whose subgroup number isn't in use. Older objects come before all others. On a live track, it's stopped when a newer one with its number has waited for too long.</summary>
    /// <param name="inUse">The numbers of those that are being read.</param>
    /// <param name="subgroup">The part, to be given to <see cref="Finish"/> at its end.</param>
    public bool TryRead(HashSet<ulong> inUse, [NotNullWhen(true)] out SubgroupReader? subgroup)
    {
        lock (_lock)
        {
            int index;
            subgroup = TakeMissed();
            while (subgroup is null && _joined is null && (index = _waiting.FindIndex(waiting => !inUse.Contains(waiting.Subgroup))) >= 0)
            {
                subgroup = Take(index);
            }

            return subgroup is not null;
        }
    }

    /// <summary>Whether all parts have been taken and no more will come.</summary>
    public bool IsRead
    {
        get
        {
            lock (_lock)
            {
                return IsComplete && _joined is null && _waiting.Count == 0;
            }
        }
    }

    /// <param name="subgroup">What has been read.</param>
    /// <param name="isComplete">Whether nothing of it is missing. Without all of the older objects, the rest of their group isn't wanted either.</param>
    public void Finish(SubgroupReader subgroup, bool isComplete = true)
    {
        lock (_lock)
        {
            _current.Remove(subgroup);
            if (subgroup == _missed)
            {
                EndMissed(isComplete);
            }
        }
    }

    /// <summary>Has everything wait for the objects of the current group that this side has missed, unless it's a relay. Returns false if the track has had no objects.</summary>
    public bool ExpectMissed(bool isForRelay)
    {
        if (Answer.Parameters.LargestObject is not { } largest)
        {
            return false;
        }

        if (isForRelay)
        {
            _missedApart = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
        else
        {
            _joined = largest.Group;
        }

        return true;
    }

    /// <summary>Adds the stream of these objects, or goes on without their group if it's null.</summary>
    public void AddMissed(SubgroupReader? missed)
    {
        lock (_lock)
        {
            if (_missedApart is not null)
            {
                _missedApart.SetResult(missed);
            }
            else if (_joined is null)
            {
                missed?.Cancel(); // A live track has gone on without them.
            }
            else if (missed is null)
            {
                EndMissed(isComplete: false);
            }
            else
            {
                _missed = missed;
                Announce();
            }
        }
    }

    /// <summary>Counts a stream as one of those that PUBLISH_DONE tells about.</summary>
    public void Count(Task ended)
    {
        lock (_lock)
        {
            _received++;
            _ = CountAsync(ended);
            EndIfComplete();
        }
    }

    /// <summary>Says that the application waits for what comes next, until <see cref="StopWaiting"/>. The track isn't being left unread then.</summary>
    public void StartWaiting()
    {
        lock (_lock)
        {
            _reading = true;
            _idleSince = null;
            _refusing = false; // The application is reading again, so take new streams of this track once more.
        }
    }

    public void StopWaiting()
    {
        lock (_lock)
        {
            _reading = false;
            if (Timeouts.IsLive && _waiting.Count > 0) // They wait for others with the same subgroup number. If the application stops now, that's a backlog.
            {
                _idleSince = options.Time.GetTimestamp();
                ArmIdle();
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
            IsMalformed = true;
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
        lock (_lock)
        {
            while (Timeouts.IsLive && _waiting is [{ } oldest, ..] && oldest.Header.GroupId < subgroup.Header.GroupId
                && options.Time.GetElapsedTime(oldest.Since) > Timeouts.ForDatagram())
            {
                _waiting.RemoveAt(0);
                oldest.Cancel(); // An application that doesn't read would hold up the session's other tracks otherwise.
            }

            if (_refusing || subgroup.Header.GroupId <= _skipped)
            {
                subgroup.Cancel(); // The application isn't reading this live track, so its streams don't get to hold up the others.
                Count(subgroup.Ended);
                return false;
            }

            bool isAdded = !IsComplete && _waiting.Count < options.MaxWaitingStreams;
            if (isAdded)
            {
                _waiting.Add(subgroup);
                Announce();
            }

            Count(subgroup.Ended); // After it's been added, because this can be the last one.
            if (Timeouts.IsLive && !_reading && _idleSince is null) // A backlog begins with no reader waiting: start the unread clock from here.
            {
                _idleSince = options.Time.GetTimestamp();
            }

            SkipIfOld();
            ArmIdle();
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
        lock (_lock)
        {
            if (!Timeouts.IsLive || _refusing || _reading) // A reader is waiting, so the track isn't being left unread.
            {
                return;
            }

            ulong progress = _current.Aggregate(0ul, static (sum, subgroup) => unchecked(sum + subgroup.ObjectId));
            if (_current.Count > 0 && progress != _progress) // The application is still taking objects of what it's reading.
            {
                (_progress, _idleSince) = (progress, null);
                return;
            }

            if (_waiting.Count == 0) // Nothing waits, so the application is keeping up.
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
            foreach (SubgroupReader unread in _current.Concat(_waiting))
            {
                unread.Cancel();
            }

            _waiting.Clear();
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
    /// <param name="onRequest">Gets the number of the request before it goes out.</param>
    /// <returns>What the publisher said about the track, like its largest object.</returns>
    public async Task<MessageParameters> UpdateAsync(MessageParameters changes, Action<ulong>? onRequest = null)
    {
        await _updating.WaitAsync().ConfigureAwait(false);
        try
        {
            TaskCompletionSource<MessageParameters> update = _update = new(TaskCreationOptions.RunContinuationsAsynchronously);
            ulong id = nextRequestId();
            onRequest?.Invoke(id);
            await request.SendAsync(writer => new RequestUpdateMessage(id, changes).Write(writer, draft)).ConfigureAwait(false);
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
            lock (_lock)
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
        lock (_lock)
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
        lock (_lock)
        {
            _waiting.Clear(); // The application doesn't have to see these.
            _joined = null;
            Announce();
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
        lock (_lock)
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

    /// <summary>Hands out one of those that wait. Returns null if a newer one has waited for too long already, so that it's skipped. The lock protects this.</summary>
    private SubgroupReader? Take(int index)
    {
        SubgroupReader subgroup = _waiting[index];
        _waiting.RemoveAt(index);
        (_progress, _idleSince) = (null, null); // One was taken, so the unread-backlog clock resets.
        if (!Timeouts.IsLive)
        {
            return subgroup;
        }

        _current.Add(subgroup);
        SkipIfOld();
        return _current.Contains(subgroup) ? subgroup : null;
    }

    /// <summary>Stops what is being read if a newer group of the same subgroup number has waited for too long. If it isn't that long yet, this looks again later.</summary>
    private void SkipIfOld()
    {
        TimeSpan? soonest = null;
        if (Timeouts.IsLive && _waiting.Find(waiting => waiting.Header.GroupId > _joined) is { } newer)
        {
            soonest = Timeouts.ForDatagram() - options.Time.GetElapsedTime(newer.Since);
            if (soonest <= TimeSpan.Zero)
            {
                _missed?.Cancel();
                EndMissed(isComplete: false);
                soonest = null;
            }
        }

        for (int i = _current.Count - 1; i >= 0; i--)
        {
            SubgroupReader current = _current[i];
            if (_waiting.Find(waiting => waiting.Subgroup == current.Subgroup) is not { } next || next.Header.GroupId <= current.Header.GroupId)
            {
                continue;
            }

            TimeSpan left = Timeouts.ForDatagram() - options.Time.GetElapsedTime(next.Since);
            if (left <= TimeSpan.Zero)
            {
                _current.RemoveAt(i);
                current.Cancel();
            }
            else if (!(soonest < left))
            {
                soonest = left;
            }
        }

        if (soonest is { } time)
        {
            _skipping ??= options.Time.CreateTimer(static self => ((Subscription)self!).LookAgain(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            _skipping.Change(time + TimeSpan.FromMilliseconds(1), Timeout.InfiniteTimeSpan);
        }
    }

    /// <summary>Hands out the older objects, if they're there and nobody has them yet. The lock protects this.</summary>
    private SubgroupReader? TakeMissed()
    {
        if (_readsMissed || _missed is null)
        {
            return null;
        }

        _readsMissed = true;
        if (Timeouts.IsLive)
        {
            _current.Add(_missed);
        }

        return _missed;
    }

    /// <summary>Lets the others go on, or only those of newer groups if something is missing. The lock protects this.</summary>
    private void EndMissed(bool isComplete)
    {
        if (!isComplete)
        {
            _skipped = _joined;
            foreach (SubgroupReader rest in _waiting.Where(rest => rest.Header.GroupId <= _skipped))
            {
                rest.Cancel();
            }

            _waiting.RemoveAll(rest => rest.Header.GroupId <= _skipped);
        }

        (_joined, _missed) = (null, null);
        Announce();
    }

    private void LookAgain()
    {
        lock (_lock)
        {
            SkipIfOld();
        }
    }

    private void Announce()
    {
        _news?.TrySetResult();
        _news = null;
        _onSubgroup?.Invoke();
    }

    private void End()
    {
        Complete();
        _datagrams.Writer.TryComplete();
    }

    private void Complete()
    {
        lock (_lock)
        {
            IsComplete = true;
            Announce();
        }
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
