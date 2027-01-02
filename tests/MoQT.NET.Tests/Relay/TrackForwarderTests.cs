using MoQT.NET.Relay;

namespace MoQT.NET.Tests.Relay;

public class TrackForwarderTests
{
    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Datagrams_that_came_early_are_not_left_waiting()
    {
        var track = new PublishedTrack(new(["a"], "b"));
        Subscription from = await TakeAsync(track);
        track.TrySendDatagram(new byte[] { 5 });
        await Wait.UntilAsync(() => from.Unread.Datagrams == 1);
        var to = new PublishedTrack(track.Name, [], largest: null);

        Task forwarding = ForwardAsync(from, new(to, maxRemembered: 10, from));

        Location? largest = null;
        await Assert.ThrowsAsync<InvalidOperationException>(() => to.AddSubscriberAsync(
            (seen, _, _) =>
            {
                largest = seen;
                throw new InvalidOperationException(); // Nobody subscribes here.
            },
            Cancel));
        Assert.NotNull(largest);
        await track.DisposeAsync();
        await forwarding;
    }

    [Fact]
    public async Task Older_objects_are_kept_as_they_are()
    {
        var track = new PublishedTrack(new(["a"], "b")) { MaxNewestGroupSize = 1000 };
        SubgroupWriter subgroup = track.StartSubgroup(new(0, GroupId: 5, SubgroupId: 3, Priority: 9, HasProperties: true, EndsGroup: false, StartsSubgroup: true));
        track.Send(subgroup, objectId: 0, [1], [0x3c, 1]);
        Subscription from = await TakeAsync(track);
        PublishedTrack to = Pass(from);

        Task forwarding = ForwardAsync(from, new(to, maxRemembered: 10, from));
        await to.WaitForMissedAsync(5);

        KeptObject kept = Assert.Single(to.NewestGroup.Objects);
        Assert.Equal((0ul, 3ul, (byte)9), (kept.Item.Id, kept.SubgroupId!.Value, kept.Priority));
        Assert.Equal([1], kept.Item.Payload.ToArray());
        Assert.Equal([0x3c, 1], kept.Item.Properties.ToArray());
        track.End(subgroup);
        await track.DisposeAsync();
        await forwarding;
    }

    [Fact]
    public async Task Nobody_waits_for_older_objects_of_a_track_that_was_dropped()
    {
        var track = new PublishedTrack(new(["a"], "b")) { MaxNewestGroupSize = 1000 };
        await track.StartGroup().WriteAsync(new byte[] { 1 }, Cancel);
        Subscription from = await TakeAsync(track, room: new TaskCompletionSource().Task);
        Task forwarding = ForwardAsync(from, new(Pass(from), maxRemembered: 10, from));

        from.Cancel();

        await forwarding.WaitAsync(TimeSpan.FromSeconds(2), Cancel); // Less than the time that the publisher has for them.
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Another_publisher_doesnt_end_the_wait_for_older_objects(bool hasSome)
    {
        var track = new PublishedTrack(new(["a"], "b")) { MaxNewestGroupSize = 1000 };
        await track.StartGroup().WriteAsync(new byte[] { 1 }, Cancel);
        var same = new PublishedTrack(track.Name) { MaxNewestGroupSize = 1 << 20 };
        await (hasSome ? same.StartGroup().WriteAsync(new byte[100_000], Cancel).AsTask() : Task.CompletedTask);
        Subscription from = await TakeAsync(track, room: new TaskCompletionSource().Task), other = await TakeAsync(same);
        PublishedTrack to = Pass(from);
        var joiner = new SubgroupJoiner(to, maxRemembered: 10, from);
        Task forwarding = ForwardAsync(from, joiner);
        await same.DisposeAsync();

        await ForwardAsync(other, joiner);

        Assert.False(to.WaitForMissedAsync(from.Answer.Parameters.LargestObject!.Value.Group).IsCompleted);
        if (hasSome)
        {
            SubgroupReader missed = (await other.Missed!)!;
            await missed.ReadAsync();
            await Assert.ThrowsAnyAsync<Exception>(async () => await missed.ReadAsync()); // The rest of it was refused.
        }

        from.Cancel();
        await forwarding;
    }

    // Section "Multiple Publishers": "The Relay SHOULD attempt to deduplicate Objects before forwarding".
    [Fact]
    public async Task An_object_that_comes_again_isnt_passed_on()
    {
        var track = new PublishedTrack(new(["a"], "b")) { MaxNewestGroupSize = 1000 };
        var to = new PublishedTrack(track.Name) { MaxNewestGroupSize = 1000 };
        Subscription from = await TakeAsync(track), subscriber = await TakeAsync(to);
        Task forwarding = ForwardAsync(from, new(to, maxRemembered: 10, from));

        Assert.Equal("from its start: 0 1", await SendAsync(0, 1));
        Assert.Equal("later: 2 3", await SendAsync(0, 1, 2, 3));
        SendAll(1, 2); // Nothing of this is new, so it has no stream.
        Assert.Equal("later: 7", await SendAsync(7));
        Assert.Equal("later: 6 7 8", await SendAsync(6, 7, 8)); // A stream can't leave out objects, so only the first ones can be missing.
        Assert.Equal("later: ", await SendAsync()); // It only says that the group has ended.
        track.TrySend(new ObjectDatagram(0, GroupId: 6, ObjectId: 0, Priority: null, new byte[] { 1 }));
        track.TrySend(new ObjectDatagram(0, GroupId: 6, ObjectId: 0, Priority: null, new byte[] { 2 }));
        track.TrySend(new ObjectDatagram(0, GroupId: 6, ObjectId: 1, Priority: null, new byte[] { 3 }));
        await Wait.UntilAsync(() => subscriber.Unread.Datagrams == 2);

        await track.DisposeAsync();
        await forwarding;

        async Task<string> SendAsync(params ulong[] ids)
        {
            SendAll(ids);
            SubgroupReader reader = await subscriber.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
            var read = new List<ulong>();
            while (await reader.ReadAsync())
            {
                read.Add(reader.ObjectId);
            }

            return $"{(reader.Header.StartsSubgroup ? "from its start" : "later")}: {string.Join(' ', read)}";
        }

        void SendAll(params ulong[] ids)
        {
            SubgroupWriter subgroup = track.StartSubgroup(new(0, GroupId: 5, SubgroupId: 3, Priority: 9, HasProperties: false, EndsGroup: ids is [], StartsSubgroup: ids is [0, ..]));
            Array.ForEach(ids, id => track.Send(subgroup, id, [1], []));
            track.End(subgroup);
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task A_stream_goes_on_in_another_track_if_it_starts_over(ulong firstOfOther)
    {
        var track = new PublishedTrack(new(["a"], "b"));
        SubgroupJoiner before = new(new(track.Name), maxRemembered: 10), after = new(new(track.Name), maxRemembered: 10), current = before;
        Subscription from = await TakeAsync(track), old = await TakeAsync(before.Track), other = await TakeAsync(after.Track);
        Task forwarding = new TrackForwarder(from, () => current, StartOver).RunAsync();
        SubgroupWriter subgroup = track.StartSubgroup(new(0, GroupId: 5, SubgroupId: 3, Priority: 9, HasProperties: false, EndsGroup: false, StartsSubgroup: true));
        SubgroupReader? cutOff = null;
        if (firstOfOther > 0)
        {
            track.Send(subgroup, objectId: 0, [1], []);
            cutOff = await old.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
            Assert.True(await cutOff.ReadAsync());
        }

        track.Send(subgroup, firstOfOther, [1], []);

        SubgroupReader reader = await other.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        Assert.True(await reader.ReadAsync());
        Assert.Equal((firstOfOther, firstOfOther == 0), (reader.ObjectId, reader.Header.StartsSubgroup));
        Task ending = before.Track.EndAsync(PublishDoneStatus.InternalError, "");
        await (cutOff is null ? Task.CompletedTask : Assert.ThrowsAnyAsync<MoqtException>(async () => await cutOff.ReadAsync())); // It isn't complete.
        from.Cancel();
        await Task.WhenAll(forwarding, ending);

        void StartOver(Location location)
        {
            if (location.Object == firstOfOther)
            {
                current = after;
                before.Stop();
            }
        }
    }

    /// <param name="hasAll">Whether the publisher has the third object.</param>
    /// <param name="expected">The streams that a subscriber gets: the objects, with + if it has properties, ! if the rest is missing and ~ if the start is.</param>
    [Theory]
    [InlineData(true, "0 2+ 5 ., 1 3 6 .")]
    [InlineData(false, "0 !, 1 !, ~5 ., ~6 .")] // What was missed ends there.
    public async Task What_was_missed_goes_to_the_streams_it_belongs_to(bool hasAll, string expected)
    {
        var track = new PublishedTrack(new(["a"], "b")) { MaxNewestGroupSize = 1000 };
        var header = new SubgroupHeader(0, GroupId: 5, SubgroupId: 3, Priority: 9, HasProperties: false, EndsGroup: true, StartsSubgroup: true);
        SubgroupWriter even = track.StartSubgroup(header with { SubgroupId = 4, HasProperties = true }), odd = track.StartSubgroup(header);
        track.Send(even, objectId: 0, [1], []);
        track.Send(odd, objectId: 1, [1], []);
        if (hasAll)
        {
            track.Send(even, objectId: 2, [1], [0x3c, 1]);
        }

        track.Send(odd, objectId: 3, [1], []);
        var joiner = new SubgroupJoiner(new(track.Name) { ReorderingTimeout = TimeSpan.FromSeconds(30) }, maxRemembered: 10);
        Subscription subscriber = await TakeAsync(joiner.Track), from = await TakeAsync(track);
        JoinedStream lost = joiner.Join(header, publisher: null);
        await lost.SendAsync(objectId: 1, new byte[] { 1 }, default, ObjectStatus.Normal, Cancel);
        lost.Hold();

        int count = 0;
        Task<List<Task<string>>> reading = subscriber.ReadSubgroupsAsync(Cancel).Take(expected.Split(',').Length).Select(ReadAsync).ToListAsync(Cancel).AsTask();

        Task forwarding = new TrackForwarder(from, () => joiner, publisher: new(session: 1, isAskedFor: false) { IsBack = true }).RunAsync();
        await Wait.UntilAsync(() => count == (hasAll ? 4 : 2)); // A stream that is cut off before that may not be seen.
        track.Send(even, objectId: 5, [1], []);
        track.Send(odd, objectId: 6, [1], []);
        await track.DisposeAsync();

        Assert.Equal(expected, string.Join(", ", (await Task.WhenAll(await reading)).Order(StringComparer.Ordinal)));
        await forwarding;

        async Task<string> ReadAsync(SubgroupReader stream)
        {
            string read = stream.Header.StartsSubgroup ? "" : "~";
            try
            {
                while (await stream.ReadAsync())
                {
                    Interlocked.Increment(ref count);
                    read += $"{stream.ObjectId}{(stream.Properties.IsEmpty ? "" : "+")} ";
                }

                return read + ".";
            }
            catch (MoqtException)
            {
                return read + "!";
            }
        }
    }

    private static Task<PublishDoneStatus> ForwardAsync(Subscription from, SubgroupJoiner to) => new TrackForwarder(from, () => to).RunAsync();

    private static PublishedTrack Pass(Subscription from)
    {
        var to = new PublishedTrack(from.Track, [], from.Answer.Parameters.LargestObject) { MaxNewestGroupSize = 1000 };
        to.ExpectMissed();
        return to;
    }

    /// <summary>Takes a track from its start, as a relay does.</summary>
    /// <param name="track">The publisher's track.</param>
    /// <param name="room">Completes when the publisher can open streams.</param>
    internal static async Task<Subscription> TakeAsync(PublishedTrack track, Task? room = null)
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair();
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel);
        MoqtSession publisher = await MoqtSession.StartAsync(server, isServer: true, new(), Cancel), relay = await connecting;
        Task<Subscription> subscribing = relay.SubscribeAsync(track.Name, TrackStart.CurrentGroup, Delivery.Complete, isForRelay: true, Cancel);
        SubscribeRequest request = await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        server.Room = room ?? Task.CompletedTask;
        await request.AcceptAsync(track);
        return await subscribing;
    }
}
