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
[SuppressMessage("Design", "CA1001", Justification = "A source without a timer has nothing to dispose of.")]
internal sealed class Publication(
    ITransportConnection connection, RequestStream request, ulong trackAlias, MessageParameters wishes, Location? largest, byte[] properties, TimeProvider? time = null)
{
    public const byte DefaultPriority = 128; // Sections "SUBSCRIBER PRIORITY Parameter" and "DEFAULT PUBLISHER PRIORITY"
    private const ulong FetchHeaderType = 0x5; // Section "Fetch Header"

    private readonly CancellationTokenSource _over = new();
    private readonly Lock _lock = new();
    private readonly MessageWriter _datagram = new();
    private LocationRange _range = (wishes.Filter ?? default).Resolve(largest);
    private Location? _largest = largest;
    private byte _priority = wishes.SubscriberPriority ?? DefaultPriority;
    private bool _isPaused = wishes.Forward == false;
    private ulong _streamCount;
    private bool _hasEnded;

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

    /// <summary>Completes if the subscriber asks for the subscription to be moved.</summary>
    public Task<GoawayMessage> Goaway => request.Goaway;

    /// <summary>How long the track's data can wait, if it's live.</summary>
    public DeliveryTimeouts Timeouts { get; } = new(properties, wishes);

    public TimeProvider Time => time ?? TimeProvider.System;

    /// <summary>Section "GROUP ORDER Parameter": whether the subscriber asked for descending order.</summary>
    public bool WantsNewestFirst { get; } = wishes.GroupOrder == GroupOrder.Descending;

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
            return !_isPaused && !Over.IsCancellationRequested && !_range.StartsAfter(location) && !_range.EndsBefore(location);
        }
    }

    /// <summary>Follows what the subscriber changes until it cancels. If it only stops talking, the subscription goes on.</summary>
    public async Task RunAsync(Action<ulong> checkRequestId)
    {
        Task ending = WaitForEndAsync();
        Task refusing = Task.CompletedTask;
        try
        {
            while (await request.ReadAsync().ConfigureAwait(false) is ({ } type, var body))
            {
                var update = RequestUpdateMessage.Read(type == RequestUpdateMessage.Type ? body.Span : throw RequestStream.Unexpected(type, isPublisher: true), connection.Draft);
                checkRequestId(update.RequestId);
                await UpdateAsync(update.Parameters).ConfigureAwait(false);
                if (update.Parameters.HasFill)
                {
                    await refusing.ConfigureAwait(false); // Only one at a time waits for room, and changes without a fill go on.
                    refusing = RefuseFillAsync(update.RequestId, update.Parameters);
                }
            }
        }
        catch (QuicException)
        {
            request.Cancel(); // Which ends it for this side too.
        }

        await ending.ConfigureAwait(false);
    }

    /// <summary>
    /// Draft 22, section "Fill Semantics": a publisher that can't send older objects "MUST open a fill fetch stream and reset it immediately".
    /// It doesn't open one while the subscription is paused, or if there are no such objects.
    /// </summary>
    public async Task RefuseFillAsync(ulong requestId, MessageParameters parameters)
    {
        lock (_lock)
        {
            if (!parameters.HasFill || _isPaused || _largest is null)
            {
                return;
            }
        }

        try
        {
            ITransportStream stream = await OpenStreamAsync(DefaultPriority, Over).ConfigureAwait(false);
            var header = new MessageWriter();
            header.WriteNumber(FetchHeaderType);
            header.WriteNumber(requestId);
            await header.SendAsync(stream).ConfigureAwait(false);
            stream.Reset((ulong)StreamError.InternalError);
        }
        catch (Exception e) when (e is QuicException or OperationCanceledException)
        {
            // Nobody is waiting for it any more.
        }
    }

    private async Task WaitForEndAsync()
    {
        await request.Ended.ConfigureAwait(false);
        _over.Cancel();
    }

    private async Task UpdateAsync(MessageParameters changes)
    {
        try
        {
            changes.ThrowIfUnsupported();
        }
        catch (RequestException e)
        {
            await request.SendAsync(e.Answer.Write).ConfigureAwait(false);
            await EndAsync(PublishDoneStatus.UpdateFailed, e.Answer.Reason).ConfigureAwait(false);
            return;
        }

        var answer = new MessageParameters();
        lock (_lock)
        {
            _isPaused = !(changes.Forward ?? !_isPaused);
            _priority = changes.SubscriberPriority ?? _priority;
            Timeouts.Change(changes);
            _range = changes.Filter?.Resolve(_largest) ?? _range;
            answer.LargestObject = _largest;
        }

        await request.SendAsync(writer => new RequestOkMessage(answer).Write(writer, connection.Draft, ParameterScope.SubscriptionUpdateOk)).ConfigureAwait(false);
    }

    /// <summary>Opens a stream for a subgroup. Section "Scheduling Algorithm": the subscriber's priority counts before the publisher's.</summary>
    public async Task<ITransportStream> OpenStreamAsync(byte priority, CancellationToken cancellationToken)
    {
        int rank = (_priority << 8) | priority;
        ITransportStream stream = await connection.OpenStreamAsync(
            bidirectional: false, (ushort)Math.Min(ushort.MaxValue - rank, RequestStream.Priority - 1), cancellationToken).ConfigureAwait(false);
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
