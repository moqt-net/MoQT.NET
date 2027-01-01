using System.Diagnostics.CodeAnalysis;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Subscriptions": a track that this side sends to one subscriber.</summary>
/// <param name="connection">Where its streams go.</param>
/// <param name="request">The subscriber's request.</param>
/// <param name="trackAlias">The number that the track's objects name it by. No other track in the session gets it.</param>
/// <param name="wishes">What the subscriber asked for.</param>
/// <param name="largest">The largest object that the track has had, which some filters start from.</param>
/// <param name="properties">The track's own properties, as keys and values.</param>
/// <param name="time">What its limits are measured with, if it isn't the system's clock.</param>
/// <param name="track">What may have older objects of the track.</param>
[SuppressMessage("Design", "CA1001", Justification = "A source without a timer has nothing to dispose of.")]
internal sealed class Publication(
    ITransportConnection connection, RequestStream request, ulong trackAlias, MessageParameters wishes, Location? largest, byte[] properties, TimeProvider? time = null, PublishedTrack? track = null)
{
    public const byte DefaultPriority = 128; // Sections "SUBSCRIBER PRIORITY Parameter" and "DEFAULT PUBLISHER PRIORITY"

    private readonly CancellationTokenSource _over = new();
    private readonly Lock _lock = new();
    private readonly MessageWriter _datagram = new();
    private readonly CancellationTokenSource _cancelled = new();
    private LocationFilter _filter = wishes.Filter ?? default;
    private LocationRange _range = (wishes.Filter ?? default).Resolve(largest);
    private Location? _largest = largest;
    private Location? _joined = largest; // Draft 18, section "Subscriptions": the "Joining Location", up to where the subscriber has missed the track.
    private byte _priority = wishes.SubscriberPriority ?? DefaultPriority;
    private bool _isPaused = wishes.Forward == false;
    private ulong _streamCount;
    private bool _hasEnded;
    private Task _filling = Task.CompletedTask;
    private TaskCompletionSource? _opened;

    /// <summary>Cancelled when either side ends the subscription.</summary>
    public CancellationToken Over => _over.Token;

    /// <summary>Completes when the subscriber knows that the subscription has ended, or no longer listens.</summary>
    public Task Ended => request.Ended;

    /// <summary>Whether this side has ended the subscription. The subscriber may not know that yet.</summary>
    public bool HasEnded
    {
        get
        {
            lock (_lock)
            {
                return _hasEnded;
            }
        }
    }

    /// <summary>Why this side has ended it. Null if it hasn't.</summary>
    public PublishDoneStatus? Status { get; private set; }

    /// <summary>Completes when there's a stream for the older objects that the subscriber has asked for, or when it won't get any.</summary>
    public Task FillOpened => _opened is null ? Task.CompletedTask : Task.WhenAny(_opened.Task, _filling);

    /// <summary>Completes if the subscriber asks for the subscription to be moved.</summary>
    public Task<GoawayMessage> Goaway => request.Goaway;

    /// <summary>How long the track's data can wait, if it's live.</summary>
    public DeliveryTimeouts Timeouts { get; } = new(properties, wishes);

    public TimeProvider Time => time ?? TimeProvider.System;

    /// <summary>Section "GROUP ORDER Parameter": whether the subscriber asked for descending order.</summary>
    public bool WantsNewestFirst { get; } = wishes.GroupOrder == GroupOrder.Descending;

    /// <summary>The order that the subscriber asked for, or else the track's own.</summary>
    private GroupOrder? Order => wishes.GroupOrder ?? (GroupOrder?)new MessageReader(properties).FindNumber(PropertyType.DefaultPublisherGroupOrder);

    /// <summary>Whether the first object of a subgroup can have timeouts of its own.</summary>
    public bool HasTimeoutsOnObjects => connection.Draft.HasTimeoutsOnObjects;

    /// <summary>Starts a part of a group. The subscriber hears of it with its first object.</summary>
    /// <param name="groupId">The group that its objects are in.</param>
    /// <param name="subgroupId">Tells it from the group's other parts.</param>
    /// <param name="priority">How it compares with the rest of the track. 0 is sent first.</param>
    /// <param name="hasProperties">Whether its objects can have properties.</param>
    /// <param name="startsSubgroup">Whether it starts with the first object that this part has.</param>
    /// <param name="endsGroup">Whether it has the last object of the group.</param>
    /// <param name="onPartSent">Hears of each part of a payload that has been sent, with its length.</param>
    public SubgroupSender OpenSubgroup(
        ulong groupId, ulong subgroupId = 0, byte priority = DefaultPriority, bool hasProperties = false, bool startsSubgroup = true, bool endsGroup = false, Action<int>? onPartSent = null) =>
        new(this, new(trackAlias, groupId, subgroupId, priority, hasProperties, endsGroup, startsSubgroup), onPartSent);

    /// <summary>Sends an object in a datagram, which can get lost. Returns false if the subscriber doesn't want it or it's dropped here.</summary>
    /// <param name="datagram">The object. This fills in the alias of its track.</param>
    public bool TrySend(ObjectDatagram datagram)
    {
        lock (_lock)
        {
            if (!Includes(new(datagram.GroupId, datagram.ObjectId)) || _hasEnded || datagram.Payload.Length > connection.MaxDatagramSize)
            {
                return false;
            }

            _datagram.Clear();
            (datagram with { TrackAlias = trackAlias }).Write(_datagram);
            return connection.TrySendDatagram(_datagram.Written, Timeouts.ForDatagram());
        }
    }

    /// <summary>Tells the subscriber that there won't be anything new. Subgroups that haven't ended are cut off. Only the first call counts.</summary>
    public async Task EndAsync(PublishDoneStatus status, string reason)
    {
        PublishDoneMessage message;
        lock (_lock)
        {
            if (_hasEnded)
            {
                return;
            }

            (_hasEnded, Status) = (true, status);
            message = new(status, _streamCount, reason);
        }

        _over.Cancel();
        await request.SendAsync(message.Write, endStream: true).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether the subscriber wants an object now. Section "Pausing Subscriptions": it can also want nothing for a while.
    /// Ask this for every object, because each counts for the largest one that the publisher tells about.
    /// </summary>
    public bool Includes(Location location)
    {
        lock (_lock)
        {
            _largest = _largest is { } last && last.IsAtLeast(location) ? last : location;
            return IsWanted(location);
        }
    }

    /// <summary>Whether the subscriber wants whatever still comes of a group, to its end.</summary>
    public bool WantsEnd(ulong groupId)
    {
        lock (_lock)
        {
            return IsWanted(new(groupId, ulong.MaxValue));
        }
    }

    /// <summary>Follows what the subscriber changes until it cancels. If it only stops talking, the subscription goes on.</summary>
    /// <param name="checkRequestId">Checks the ID of an update.</param>
    /// <param name="requestId">The request that started the subscription.</param>
    public async Task RunAsync(Action<ulong> checkRequestId, ulong requestId = 0)
    {
        Task ending = WaitForEndAsync();
        _filling = FillAsync(requestId, wishes.Fill, FindFill(wishes.Fill, _joined)); // Which is what the subscriber has been told so far.
        try
        {
            while (await request.ReadAsync().ConfigureAwait(false) is ({ } type, var body))
            {
                var update = RequestUpdateMessage.Read(type == RequestUpdateMessage.Type ? body.Span : throw RequestStream.Unexpected(type, isPublisher: true), connection.Draft);
                checkRequestId(update.RequestId);
                if (await UpdateAsync(update.Parameters).ConfigureAwait(false) is { } range)
                {
                    await _filling.ConfigureAwait(false); // Only one at a time, and changes without a fill go on.
                    _filling = FillAsync(update.RequestId, update.Parameters.Fill, range);
                }
            }
        }
        catch (QuicException)
        {
            request.Cancel(); // Which ends it for this side too.
        }

        await ending.ConfigureAwait(false);
        await _filling.ConfigureAwait(false);
    }

    /// <summary>Drafts 22 and 23, section "Fill Semantics": finds what a fill is about. Returns null if it gets no stream.</summary>
    /// <param name="fill">What the subscriber asks for, if it does.</param>
    /// <param name="last">The largest object that the subscriber is told about, which "the fill range never extends beyond".</param>
    private LocationRange? FindFill(MessageParameters? fill, Location? last)
    {
        if (fill is null || _isPaused || last is not { } end)
        {
            return null;
        }

        LocationRange range = (fill.Filter ?? _filter).Resolve(last);
        range = range with { End = range.EndsBefore(end) ? range.End : end };
        return range.StartsAfter(range.End) ? null : range;
    }

    /// <summary>Sends older objects, or says that the track doesn't have them. If that isn't possible, "it MUST open a fill fetch stream and reset it immediately after the FETCH_HEADER".</summary>
    private async Task FillAsync(ulong requestId, MessageParameters? fill, LocationRange? range)
    {
        if (range is not ({ } start, { } end))
        {
            return;
        }

        if (track is not null && (start.Group == end.Group || (fill!.GroupOrder ?? Order) != GroupOrder.Descending))
        {
            _opened = new(TaskCreationOptions.RunContinuationsAsynchronously);
            await new MissedObjects(track, start, end).SendAsync(OpenAsync, _cancelled.Token).ConfigureAwait(false);
            return;
        }

        try
        {
            FetchStream stream = await OpenAsync(Over).ConfigureAwait(false);
            await stream.FlushAsync().ConfigureAwait(false);
            stream.Reset(StreamError.InternalError);
        }
        catch (Exception e) when (e is QuicException or OperationCanceledException)
        {
            // Nobody is waiting for it any more.
        }

        async Task<FetchStream> OpenAsync(CancellationToken giveUp)
        {
            ITransportStream stream = await OpenStreamAsync(track?.Priority ?? DefaultPriority, giveUp, fill!.SubscriberPriority).ConfigureAwait(false);
            _opened?.TrySetResult();
            return new(stream, requestId, connection.Draft);
        }
    }

    /// <summary>Draft 18, section "Joining Fetches": finds what the subscriber asks for. Fails with a <see cref="RequestException"/> if it can't have that.</summary>
    public MissedObjects FindMissed(JoiningFetchMessage message)
    {
        Location? joined;
        lock (_lock)
        {
            joined = _isPaused ? null : _joined;
        }

        if (joined is not { } end || (!message.IsRelative && message.Start > end.Group))
        {
            throw new RequestException(new(RequestError.InvalidRange, "The subscription is paused, or the track had no such objects when it started."));
        }

        ulong first = message.IsRelative ? end.Group - Math.Min(end.Group, message.Start) : message.Start;
        return track is { MaxNewestGroupSize: > 0 } && (first == end.Group || message.Parameters.GroupOrder != GroupOrder.Descending)
            ? new(track, new(first, 0), end)
            : throw new RequestException(new(RequestError.NotSupported, "Older objects aren't kept, or can't be sent in this order."));
    }

    /// <summary>Answers a fetch, and sends its objects until the subscriber cancels it. They don't count as a stream of the subscription.</summary>
    public async Task SendMissedAsync(MissedObjects missed, JoiningFetchMessage message, RequestStream fetch)
    {
        await fetch.SendAsync(new FetchOkMessage(missed.End, properties).Write).ConfigureAwait(false);
        var cancelling = new CancellationTokenSource();
        _ = CancelAsync();
        await missed.SendAsync(
            async giveUp => new(
                await connection.OpenStreamAsync(bidirectional: false, GetStreamPriority(message.Parameters.SubscriberPriority ?? DefaultPriority, track!.Priority), giveUp).ConfigureAwait(false),
                message.RequestId,
                connection.Draft),
            cancelling.Token).ConfigureAwait(false);
        await fetch.SendAsync(endStream: true).ConfigureAwait(false);

        async Task CancelAsync()
        {
            await fetch.Ended.ConfigureAwait(false);
            cancelling.Cancel();
        }
    }

    private bool IsWanted(Location location) => !_isPaused && !Over.IsCancellationRequested && !_range.StartsAfter(location) && !_range.EndsBefore(location);

    private async Task WaitForEndAsync()
    {
        await request.Ended.ConfigureAwait(false);
        if (!HasEnded) // Otherwise, the subscriber only knows that there are no more objects, and can still wait for older ones.
        {
            _cancelled.Cancel();
        }

        _over.Cancel();
    }

    /// <summary>Returns which older objects the subscriber wants now, if any.</summary>
    private async Task<LocationRange?> UpdateAsync(MessageParameters changes)
    {
        try
        {
            changes.ThrowIfUnsupported();
        }
        catch (RequestException e)
        {
            await request.SendAsync(e.Answer.Write).ConfigureAwait(false);
            await EndAsync(PublishDoneStatus.UpdateFailed, e.Answer.Reason).ConfigureAwait(false);
            return null;
        }

        var answer = new MessageParameters();
        LocationRange? fill;
        lock (_lock)
        {
            _joined = _isPaused && changes.Forward == true ? _largest : _joined;
            _isPaused = !(changes.Forward ?? !_isPaused);
            _priority = changes.SubscriberPriority ?? _priority;
            Timeouts.Change(changes);
            _filter = changes.Filter ?? _filter;
            _range = changes.Filter?.Resolve(_largest) ?? _range;
            fill = FindFill(changes.Fill, _largest);
            answer.LargestObject = _largest;
        }

        await request.SendAsync(writer => new RequestOkMessage(answer).Write(writer, connection.Draft, ParameterScope.SubscriptionUpdateOk)).ConfigureAwait(false);
        return fill;
    }

    /// <summary>Section "Scheduling Algorithm": the subscriber's priority counts before the publisher's.</summary>
    private static ushort GetStreamPriority(byte subscriber, byte publisher) =>
        (ushort)Math.Min(ushort.MaxValue - ((subscriber << 8) | publisher), RequestStream.Priority - 1);

    /// <summary>Opens a stream for a subgroup, or for older objects, which can have a priority of their own.</summary>
    public async Task<ITransportStream> OpenStreamAsync(byte priority, CancellationToken cancellationToken, byte? subscriberPriority = null)
    {
        ITransportStream stream = await connection.OpenStreamAsync(bidirectional: false, GetStreamPriority(subscriberPriority ?? _priority, priority), cancellationToken).ConfigureAwait(false);
        lock (_lock)
        {
            if (!_hasEnded)
            {
                _streamCount++;
                return stream;
            }
        }

        stream.Reset((ulong)StreamError.Cancelled);
        throw new OperationCanceledException(Over); // The subscriber has been told how many streams there are.
    }
}
