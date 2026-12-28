using System.Diagnostics.CodeAnalysis;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Subscriptions": a track that this side sends to one subscriber.</summary>
/// <param name="connection">Where its streams go.</param>
/// <param name="request">The subscriber's request.</param>
/// <param name="trackAlias">The number that the track's objects name it by. No other track in the session gets it.</param>
/// <param name="wishes">What the subscriber asked for.</param>
/// <param name="largest">The largest object that the track has had, which some filters start from.</param>
[SuppressMessage("Design", "CA1001", Justification = "A source without a timer has nothing to dispose of.")]
internal sealed class Publication(
    ITransportConnection connection, RequestStream request, ulong trackAlias, MessageParameters wishes, Location? largest)
{
    private const byte DefaultPriority = 128; // Sections "SUBSCRIBER PRIORITY Parameter" and "DEFAULT PUBLISHER PRIORITY"

    private readonly CancellationTokenSource _over = new();
    private readonly LocationRange _range = (wishes.Filter ?? default).Resolve(largest);
    private ulong _streamCount;

    /// <summary>Cancelled when either side ends the subscription.</summary>
    public CancellationToken Over => _over.Token;

    /// <summary>Starts a part of a group. The subscriber hears of it with its first object.</summary>
    /// <param name="groupId">The group that its objects are in.</param>
    /// <param name="subgroupId">Tells it from the group's other parts.</param>
    /// <param name="priority">How it compares with the rest of the track. 0 is sent first.</param>
    /// <param name="hasProperties">Whether its objects can have properties.</param>
    public SubgroupSender OpenSubgroup(ulong groupId, ulong subgroupId = 0, byte priority = DefaultPriority, bool hasProperties = false) =>
        new(this, new(trackAlias, groupId, subgroupId, priority, hasProperties, EndsGroup: false, StartsSubgroup: true));

    /// <summary>Tells the subscriber that there won't be anything new. Subgroups that haven't ended are cut off.</summary>
    public ValueTask EndAsync(ulong statusCode, string reason)
    {
        _over.Cancel();
        new PublishDoneMessage(statusCode, _streamCount, reason).Write(request.Writer);
        return request.SendAsync(endStream: true);
    }

    /// <summary>Whether the subscriber wants an object now. Section "Pausing Subscriptions": it can also want nothing for a while.</summary>
    public bool Includes(Location location) =>
        wishes.Forward != false && !Over.IsCancellationRequested && !_range.StartsAfter(location) && !_range.EndsBefore(location);

    /// <summary>Waits for the subscriber to cancel. If it only stops talking, the subscription goes on.</summary>
    public async Task RunAsync()
    {
        Task ending = WaitForEndAsync();
        try
        {
            if ((await request.ReadAsync().ConfigureAwait(false)).Type is { } type)
            {
                throw RequestStream.Unexpected(type);
            }
        }
        catch (QuicException)
        {
            request.Cancel(); // Which ends it for this side too.
        }

        await ending.ConfigureAwait(false);
    }

    private async Task WaitForEndAsync()
    {
        await request.Ended.ConfigureAwait(false);
        _over.Cancel();
    }

    /// <summary>Opens a stream for a subgroup. Section "Scheduling Algorithm": the subscriber's priority counts before the publisher's.</summary>
    public async Task<ITransportStream> OpenStreamAsync(byte priority)
    {
        int rank = ((wishes.SubscriberPriority ?? DefaultPriority) << 8) | priority;
        ITransportStream stream = await connection.OpenStreamAsync(
            bidirectional: false, (ushort)Math.Min(ushort.MaxValue - rank, RequestStream.Priority - 1), Over).ConfigureAwait(false);
        Interlocked.Increment(ref _streamCount);
        return stream;
    }
}
