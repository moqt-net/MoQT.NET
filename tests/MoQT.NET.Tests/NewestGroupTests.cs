namespace MoQT.NET.Tests;

// Drafts 18 and 23, section "Joining an Ongoing Track": a subscriber can only start at the beginning of a group, so someone has to have that.
public class NewestGroupTests
{
    private static readonly TrackName s_name = new(["live", "room-1"], "video");

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_track_keeps_its_newest_group_if_it_should()
    {
        PublishedTrack track = new(s_name) { MaxNewestGroupSize = 1000 }, other = new(s_name);
        Assert.Empty(track.NewestGroup.Objects);
        foreach (PublishedTrack one in (PublishedTrack[])[track, other])
        {
            await WriteGroupAsync(one, [1], [2]);
            GroupWriter group = one.StartGroup(), next = one.StartGroup();
            SubgroupWriter extra = group.StartSubgroup(priority: 200);
            await group.WriteAsync(new byte[] { 3 }, Cancel);
            await extra.WriteAsync(new byte[] { 4 }, Cancel);
            await group.DisposeAsync();
            await next.DisposeAsync(); // Nobody can start with a group that has no objects.
        }

        Assert.Equal(["0 in 0 at 128: 03", "1 in 1 at 200: 04", "2 in 0 at 128: "], Describe(track));
        Assert.Equal(ObjectStatus.EndOfGroup, track.NewestGroup.Objects[2].Item.Status);
        Assert.Empty(other.NewestGroup.Objects);
    }

    // Section "FETCH": within each group, objects are sent in the order of their numbers, with everything that their publisher gave them.
    [Fact]
    public void The_objects_of_someone_elses_group_are_put_in_order()
    {
        var track = new PublishedTrack(s_name, [], largest: null) { MaxNewestGroupSize = 1000, Priority = 50 };
        SubgroupWriter old = track.StartSubgroup(Header(group: 6, subgroup: 0)), first = track.StartSubgroup(Header(group: 7, subgroup: 3) with { Priority = 9 });
        SubgroupWriter named = track.StartSubgroup(Header(group: 7, subgroup: null)); // After its first object.

        track.Send(old, objectId: 0, [1], []);
        track.Send(first, objectId: 1, [2], [0x3C, 0x05]);
        track.Send(named, objectId: 4, [3], []);
        track.Send(named, objectId: 5, [4], []);
        track.Send(old, objectId: 3, [5], []); // Too late.
        track.Send(first, objectId: 2, [6], []);
        track.TrySend(new ObjectDatagram(TrackAlias: 0, GroupId: 7, ObjectId: 0, Priority: 8, new byte[] { 7 }, Properties: new byte[] { 0x3C, 0x06 }));
        track.Send(first, objectId: 5, [8], []); // A second one with this number.

        Assert.Equal(["0 in  at 8: 073C06", "1 in 3 at 9: 023C05", "2 in 3 at 9: 06", "4 in 4 at 50: 03", "5 in 4 at 50: 04"], Describe(track));
        Assert.Equal(7ul, track.NewestGroup.Id);
    }

    // Without its beginning, nobody could start with it.
    [Fact]
    public async Task A_group_that_is_too_large_isnt_kept()
    {
        var track = new PublishedTrack(s_name) { MaxNewestGroupSize = 1000 }; // An object counts for 100 bytes more than it has.

        await WriteGroupAsync(track, new byte[400], new byte[401], new byte[1]);
        Assert.Empty(track.NewestGroup.Objects);

        await WriteGroupAsync(track, new byte[400], new byte[400]);
        Assert.Equal(2, track.NewestGroup.Objects.Count);
    }

    [Fact]
    public async Task The_memory_of_a_group_is_only_used_again_once_there_is_a_newer_one()
    {
        var track = new PublishedTrack(s_name) { MaxNewestGroupSize = 1000 };
        await WriteGroupAsync(track, [1], [2]);
        QueuedObject[] first = [.. track.NewestGroup.Objects.Select(kept => kept.Item)];

        await WriteGroupAsync(track, [3], [4], [5]);

        Assert.Equal(["0 in 0 at 128: 03", "1 in 0 at 128: 04", "2 in 0 at 128: 05"], Describe(track));
        Assert.Equal(2, track.NewestGroup.Objects.Select(kept => kept.Item).Intersect(first).Count());
    }

    [Fact]
    public async Task Sending_a_group_to_a_subscriber_doesnt_end_its_time_in_memory()
    {
        var track = new PublishedTrack(s_name) { MaxNewestGroupSize = 1000 };
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair();
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel);
        MoqtSession publisher = await MoqtSession.StartAsync(server, isServer: true, new(), Cancel);
        Task<SubscribedTrack> subscribing = (await connecting).SubscribeAsync(s_name, cancellationToken: Cancel);
        await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(track);
        await using SubscribedTrack subscribed = await subscribing;

        await using GroupWriter group = track.StartGroup();
        for (byte i = 0; i < 3; i++)
        {
            await group.WriteAsync(new[] { i }, Cancel);
            Assert.Equal([i], (await subscribed.FirstAsync(Cancel)).Payload.ToArray());
        }

        Assert.Equal(["0 in 0 at 128: 00", "1 in 0 at 128: 01", "2 in 0 at 128: 02"], Describe(track));
    }

    [Fact]
    public async Task A_track_that_has_ended_keeps_nothing()
    {
        var track = new PublishedTrack(s_name) { MaxNewestGroupSize = 1000 };
        await WriteGroupAsync(track, [1]);

        await track.DisposeAsync();

        Assert.Empty(track.NewestGroup.Objects);
    }

    private static async Task WriteGroupAsync(PublishedTrack track, params byte[][] payloads)
    {
        await using GroupWriter group = track.StartGroup();
        foreach (byte[] payload in payloads)
        {
            await group.WriteAsync(payload, Cancel);
        }
    }

    private static SubgroupHeader Header(ulong group, ulong? subgroup) =>
        new(TrackAlias: 0, group, subgroup, Priority: null, HasProperties: false, EndsGroup: false, StartsSubgroup: true);

    private static IEnumerable<string> Describe(PublishedTrack track) => track.NewestGroup.Objects.Select(kept =>
        $"{kept.Item.Id} in {kept.SubgroupId} at {kept.Priority}: {Convert.ToHexString(kept.Item.Payload.Span)}{Convert.ToHexString(kept.Item.Properties.Span)}");
}
