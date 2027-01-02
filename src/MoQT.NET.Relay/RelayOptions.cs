namespace MoQT.NET.Relay;

/// <summary>How a relay works, if the defaults don't fit.</summary>
public sealed class RelayOptions
{
    /// <summary>
    /// Whether logs have the names of tracks, and the scopes and labels that your rules give. The default is yes.
    /// Tokens, and what is in the objects, are never logged.
    /// </summary>
    public bool LogNames { get; init; } = true;

    /// <summary>Whether logs have the network addresses that sessions come from. They are personal data in many countries, so the default is no.</summary>
    public bool LogAddresses { get; init; }

    /// <summary>
    /// How much of a track can wait for one subscriber, from 1 byte. After that, a live track skips the least important part, and a complete one is ended for
    /// that subscriber. The others don't notice. The default is 8 MiB, which is a few seconds of good video.
    /// </summary>
    public int MaxSubscriberBuffer
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            field = value;
        }
    } = 8 << 20;

    /// <summary>
    /// How long a subscriber that makes a complete track wait can take less than <see cref="MinSubscriberBytes"/> before the track ends for it.
    /// The default is 10 seconds. It can be a millisecond to about 24 days, or <see cref="Timeout.InfiniteTimeSpan"/>, with which a subscriber can hold up
    /// a track for ever if it has no others.
    /// </summary>
    public TimeSpan SubscriberTimeout
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeInfinite: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(10);

    /// <summary>How much such a subscriber has to take in each <see cref="SubscriberTimeout"/>, from 1 byte. The default is 64 KiB, which is about 50 kbit/s.</summary>
    public int MinSubscriberBytes
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            field = value;
        }
    } = 64 << 10;

    /// <summary>
    /// How large the newest group of a track can be, in bytes, to be kept for subscribers that join in the middle of it. A larger one isn't kept at all,
    /// and they only get what comes next. Each object counts for a little more than its bytes. The default is 8 MiB for each track, and with 0 nothing is kept.
    /// </summary>
    public int MaxNewestGroupSize
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            field = value;
        }
    } = 8 << 20;

    /// <summary>
    /// How long a new stream of a complete track waits for an earlier one of which a subscriber hasn't had anything yet. A lost packet can hold up the rest
    /// of a group and not the next group, and this keeps them in order. A live subscription doesn't wait. It's also how long an
    /// object waits for what may be missing before it, if its publisher starts in the middle of a stream that another one sends too,
    /// how long a publisher that is back has to start sending what was missed, and how long a group goes on for a publisher that is behind one that has left. The default is a second, and it can be 0 to about 24 days.
    /// </summary>
    public TimeSpan ReorderingTimeout
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeZero: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// How much the relay remembers of each track, so that an object that comes again isn't passed on twice. It counts ranges of objects without a gap, and
    /// most groups are one. After that, it forgets what hasn't grown for the longest time. It remembers as many streams that are complete. The default is 256, and it can be 1 or more.
    /// </summary>
    public int MaxRememberedRanges
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            field = value;
        }
    } = 256;

    /// <summary>
    /// How many sessions can publish the same track at once. Another one takes the place of the one that has been silent the longest. The default is 4, and
    /// it can be 1 or more.
    /// </summary>
    public int MaxPublishersPerTrack
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            field = value;
        }
    } = 4;

    /// <summary>
    /// How long a publisher that has announced a namespace can take to answer when someone wants a track of it. After that, the relay goes on without it, or
    /// says that there is no such track if no other one has it. The default is 5 seconds. It can be a millisecond to about 24 days.
    /// </summary>
    public TimeSpan PublisherTimeout
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value);
            field = value;
        }
    } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long the relay still takes a track that it has asked for after its last subscriber has left, so that one who comes back doesn't have to wait.
    /// The default is 5 seconds. It can be 0 to about 24 days.
    /// </summary>
    public TimeSpan UnusedTrackTime
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeZero: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long a track goes on without a publisher if the last one has lost its connection. If that one comes back in time, or another one has the track, its
    /// subscribers don't have to subscribe again. The default is 10 seconds. It can be 0, with which it ends at once, to about 24 days.
    /// If there are others, but they only send what came before the lost one's last object for this long, the track starts over with them. With 0, it doesn't.
    /// A group that was being sent stays open for as long, unless a later one starts and <see cref="ReorderingTimeout"/> has gone by. The relay asks the publisher
    /// for what came in between. It can have that while the group is its newest one, and a MoQT.NET publisher needs <see cref="PublishedTrack.MaxNewestGroupSize"/> for it.
    /// A group also ends if its publishers have sent nothing for as long and another one has a later group, because they may have crashed. With 0, it doesn't.
    /// The namespaces that a lost publisher has announced stay for as long too. Who subscribes to a track in one of them waits for it.
    /// </summary>
    public TimeSpan PublisherReturnTime
    {
        get;
        init
        {
            TimeLimit.ThrowIfOutOfRange(value, canBeZero: true);
            field = value;
        }
    } = TimeSpan.FromSeconds(10);

    /// <summary>What its limits are measured with.</summary>
    internal TimeProvider Time { get; init; } = TimeProvider.System;
}
