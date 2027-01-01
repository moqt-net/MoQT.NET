using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

// Draft 18, section "Fetch Handling", and draft 23, section "Gaps in a Fetch Stream". FetchStreamTests has the format.
public sealed class MissedObjectsTests : IDisposable
{
    private readonly TestClock _clock = new();
    private readonly CancellationTokenSource _cancel = new();
    private InMemoryConnection _here;
    private InMemoryConnection _there;

    public MissedObjectsTests() => (_here, _there) = InMemoryConnection.CreatePair(draft: 18);

    public void Dispose() => _cancel.Dispose();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Everything in the range is sent, and a FIN says that there is nothing else.
    [Fact]
    public async Task A_group_is_sent_up_to_a_place()
    {
        PublishedTrack track = CreateTrack();
        await using GroupWriter group = track.StartGroup();
        for (byte i = 0; i < 3; i++)
        {
            await group.WriteAsync(new[] { i }, Cancel);
        }

        Task sending = SendAsync(track, firstGroup: group.Id, new(group.Id, 1));
        await Wait.UntilAsync(() => _here.LastOpened?.Writes == 3);
        Assert.False(sending.IsCompleted); // It hasn't arrived.

        Assert.Equal($"0506 1c{Number(group.Id)}00800100 10800101".Replace(" ", ""), await ReadAsync());
        await sending;
    }

    // "Any gaps [...] indicate objects that do not exist", so what may exist has to be marked as unknown.
    [Fact]
    public async Task What_the_track_doesnt_have_is_unknown()
    {
        PublishedTrack track = CreateTrack();
        SubgroupWriter subgroup = track.StartSubgroup(new SubgroupHeader(0, GroupId: 5, SubgroupId: 0, Priority: 128, HasProperties: false, EndsGroup: false, StartsSubgroup: true));
        track.Send(subgroup, objectId: 1, [1], []);
        track.Send(subgroup, objectId: 3, [3], []);

        _ = SendAsync(track, firstGroup: 5, new(5, 3));
        Assert.Equal("0506 810c0500 10800101 810c0502 10800103".Replace(" ", ""), await ReadAsync());

        _ = SendAsync(track, firstGroup: 3, new(5, 4));
        Assert.Equal("0506 810c04ffffffffffffffffff 810c0500 10800101 810c0502 10800103 810c0504".Replace(" ", ""), await ReadAsync());

        _ = SendAsync(track, firstGroup: 4, new(4, 7)); // It had that once.
        Assert.Equal("0506 810c0407".Replace(" ", ""), await ReadAsync());
    }

    // Draft 23, section "Gaps in a Fetch Stream": a publisher "MUST follow the last Object in the response with End of Group if it is known to end its Group".
    // End of Group is 0x80. That the group has ended can come from the header of a stream, once all of it is there, or from a datagram.
    [Theory]
    [InlineData(23, true, true, 1, "8080")]
    [InlineData(18, true, true, 1, "")] // It doesn't have this.
    [InlineData(23, false, true, 1, "")]
    [InlineData(23, true, false, 1, "")]
    [InlineData(23, true, true, 0, "")] // There is another object, which the subscriber didn't ask for.
    public async Task The_last_object_of_a_group_is_marked(int draft, bool endsGroup, bool isComplete, ulong last, string mark)
    {
        (_here, _there) = InMemoryConnection.CreatePair(draft);
        PublishedTrack track = CreateTrack();
        SubgroupWriter older = Start(4);
        for (ulong id = 5; id <= 6; id++)
        {
            SubgroupWriter subgroup = Start(id);
            track.Send(subgroup, objectId: 0, [0], []);
            track.Send(subgroup, objectId: 1, [1], []);
            track.End(older);
            _ = SendAsync(track, firstGroup: id, new(id, last));
            Assert.Equal($"05061c0{id}00800100" + (last == 1 ? "10800101" : ""), await ReadAsync()); // It hasn't ended yet.

            track.End(subgroup, isComplete);
            _ = SendAsync(track, firstGroup: id, new(id, last));
            Assert.Equal($"05061c0{id}00800100" + (last == 1 ? "10800101" : "") + mark, await ReadAsync());
        }

        track.TrySend(new ObjectDatagram(TrackAlias: 0, GroupId: 7, ObjectId: 0, Priority: 128, new byte[] { 2 }, EndsGroup: endsGroup));
        _ = SendAsync(track, firstGroup: 7, new(7, 0));
        Assert.Equal("05065c0700800102" + (endsGroup && draft == 23 ? "8080" : ""), await ReadAsync());

        SubgroupWriter large = Start(8);
        track.Send(large, objectId: 0, new byte[1 << 20], []); // Too large to keep.
        track.End(large);
        _ = SendAsync(track, firstGroup: 8, new(8, 0));
        Assert.Equal("0506810c0800", await ReadAsync());

        SubgroupWriter Start(ulong id) =>
            track.StartSubgroup(new SubgroupHeader(0, id, SubgroupId: 0, Priority: 128, HasProperties: false, endsGroup, StartsSubgroup: true));
    }

    [Fact]
    public async Task The_objects_stay_until_they_are_sent()
    {
        PublishedTrack track = CreateTrack();
        QueuedObject[] kept = await WriteGroupAsync(track, 1, 2, 3);
        Task sending = SendAsync(track, track.NewestGroup.Id, new(track.NewestGroup.Id, 2));
        await Wait.UntilAsync(() => _here.LastOpened?.Writes == 1); // It's 100,000 bytes, and nobody reads them.

        QueuedObject[] newer = await WriteGroupAsync(track, 4, 5, 6);

        string bytes = await ReadAsync();
        Assert.All([1, 2, 3], payload => Assert.Contains(Repeat((byte)payload), bytes, StringComparison.Ordinal));
        Assert.Empty(newer.Intersect(kept));
        await sending;
        Assert.Equal(3, (await WriteGroupAsync(track, 4, 5, 6, 7, 8, 9)).Intersect(kept).Count()); // Their memory is used again.
    }

    [Fact]
    public async Task A_subscriber_that_takes_too_little_is_cut_off()
    {
        PublishedTrack track = CreateTrack();
        await WriteGroupAsync(track, 1, 2, 3);
        Task sending = SendAsync(track, track.NewestGroup.Id, new(track.NewestGroup.Id, 2));
        ITransportStream stream = await _there.AcceptStreamAsync(Cancel);
        byte[] buffer = new byte[100_000];
        await Wait.UntilAsync(() => _here.LastOpened!.Writes == 1);

        _clock.Advance(TimeSpan.FromSeconds(9));
        for (int read = 0; read < 90_000;)
        {
            read += await stream.ReadAsync(buffer);
        }

        await Wait.UntilAsync(() => _here.LastOpened!.Writes == 2);
        _clock.Advance(TimeSpan.FromSeconds(9)); // Each object has its own time.
        Assert.False(sending.IsCompleted);
        _clock.Advance(TimeSpan.FromSeconds(1));

        await sending;
        Assert.Equal((ulong)StreamError.DeliveryTimeout, (await Assert.ThrowsAsync<QuicException>(async () => await stream.ReadAsync(buffer))).ErrorCode);
    }

    // Section "Fetch State Management": after a STOP_SENDING for the request, the publisher "MUST reset the [...] unidirectional data stream".
    [Fact]
    public async Task It_stops_when_nobody_wants_it_any_more()
    {
        PublishedTrack track = CreateTrack();
        await WriteGroupAsync(track, 1, 2, 3);
        Task sending = SendAsync(track, track.NewestGroup.Id, new(track.NewestGroup.Id, 2));
        await Wait.UntilAsync(() => _here.LastOpened?.Writes == 1);

        await _cancel.CancelAsync();

        await sending;
        Assert.Equal((ulong)StreamError.Cancelled, (await Assert.ThrowsAsync<QuicException>(ReadAsync)).ErrorCode);
    }

    [Fact]
    public async Task Only_their_own_group_waits_for_older_objects()
    {
        var track = new PublishedTrack(new(["a"], "b"), [], largest: new(5, 1)) { MaxNewestGroupSize = 1000 };
        track.ExpectMissed();

        Task waiting = SendAsync(track, firstGroup: 5, new(5, 1)), other = SendAsync(track, firstGroup: 6, new(6, 0));

        Assert.Equal("0506" + "810c" + "0600", await ReadAsync());
        await other;
        Assert.False(waiting.IsCompleted);
        await _cancel.CancelAsync();
        await waiting; // Nobody wants it any more.
    }

    private static string Repeat(byte payload) => Convert.ToHexStringLower(Enumerable.Repeat(payload, 100_000).ToArray());

    private static string Number(ulong value)
    {
        var writer = new MessageWriter();
        writer.WriteNumber(value);
        return Convert.ToHexStringLower(writer.Written);
    }

    /// <summary>Writes a large object for each number, and returns where they are kept.</summary>
    private static async Task<QueuedObject[]> WriteGroupAsync(PublishedTrack track, params byte[] payloads)
    {
        await using GroupWriter group = track.StartGroup();
        foreach (byte payload in payloads)
        {
            await group.WriteAsync(Enumerable.Repeat(payload, 100_000).ToArray(), Cancel);
        }

        return [.. track.NewestGroup.Objects.Select(kept => kept.Item)];
    }

    private PublishedTrack CreateTrack() => new(new(["a"], "b"), [], largest: null) { MaxNewestGroupSize = 1 << 20, Time = _clock };

    private async Task SendAsync(PublishedTrack track, ulong firstGroup, Location end) => await new MissedObjects(track, new(firstGroup, 0), end).SendAsync(
        async giveUp => new(await _here.OpenStreamAsync(bidirectional: false, priority: 0, giveUp), requestId: 6, _here.Draft), _cancel.Token);

    /// <summary>Returns everything that comes on the next stream.</summary>
    private async Task<string> ReadAsync()
    {
        ITransportStream stream = await _there.AcceptStreamAsync(Cancel);
        byte[] bytes = new byte[400_000];
        int length = 0;
        while (await stream.ReadAsync(bytes.AsMemory(length)) is > 0 and int count)
        {
            length += count;
        }

        return Convert.ToHexStringLower(bytes.AsSpan(0, length));
    }
}
