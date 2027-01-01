using System.Buffers.Binary;

namespace MoQT.NET.Tests;

// Drafts 18 and 22, and 23 where it says so. The subscriber is the client.
public class SubscribedTrackTests
{
    private static readonly TrackName s_name = new(["live", "room-1"], "chat");

    private InMemoryConnection? _publisher;
    private Subscription? _subscription;

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Section "PUBLISH_DONE": TRACK_ENDED is "The track is no longer being published".
    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    public async Task Every_object_arrives_and_then_the_track_ends(int draft)
    {
        var published = new PublishedTrack(s_name);
        SubscribedTrack track = await SubscribeAsync(published, draft: draft);
        Assert.Equal(s_name, track.Name);
        Task<List<string>> reading = ReadAllAsync(track);

        for (byte i = 1; i <= 3; i++)
        {
            await using GroupWriter group = published.StartGroup();
            await group.WriteAsync(new[] { i }, Cancel);
            await group.WriteAsync(default, Cancel);
            await group.WriteAsync(new byte[] { i, i }, Cancel);
        }

        await published.DisposeAsync();

        Assert.Equal(["0:01", "1:", "2:0101", "0:02", "1:", "2:0202", "0:03", "1:", "2:0303"], await reading.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
    }

    // Draft 18, section "Joining Fetches", and drafts 22 and 23, section "Joining an Ongoing Track". The subscriber comes after two objects of group 5.
    [Theory]
    [InlineData(18, TrackStart.CurrentGroup, true, "5/0, 5/1", "5/2, 6/0")]
    [InlineData(22, TrackStart.CurrentGroup, true, "5/0, 5/1", "5/2, 6/0")]
    [InlineData(23, TrackStart.CurrentGroup, true, "5/0, 5/1", "5/2, 6/0")]
    [InlineData(18, TrackStart.CurrentGroup, false, "", "6/0")] // The publisher doesn't have the beginning of group 5 any more.
    [InlineData(22, TrackStart.CurrentGroup, false, "", "6/0")]
    [InlineData(23, TrackStart.CurrentGroup, false, "", "6/0")]
    [InlineData(22, TrackStart.NextObject, true, "", "5/2, 6/0")]
    public async Task A_subscriber_chooses_where_to_start(int draft, TrackStart start, bool isKept, string atOnce, string later)
    {
        var published = new PublishedTrack(s_name) { MaxNewestGroupSize = isKept ? 1000 : 0 };
        SubgroupWriter group = Start(5);
        published.Send(group, objectId: 0, [1], []);
        published.Send(group, objectId: 1, [1], []);
        SubscribedTrack track = await SubscribeAsync(published, draft: draft, start: start);
        await using IAsyncEnumerator<MoqtObject> objects = track.GetAsyncEnumerator(Cancel);
        Assert.Equal(atOnce, await ReadAsync(atOnce == "" ? 0 : 2)); // Before the next group starts, because the track only keeps its newest one.

        published.Send(group, objectId: 2, [1], []);
        published.End(group);
        published.Send(Start(6), objectId: 0, [1], []);

        Assert.Equal(later, await ReadAsync(later.Split(", ").Length));

        SubgroupWriter Start(ulong group) =>
            published.StartSubgroup(new(0, group, SubgroupId: 0, Priority: 128, HasProperties: false, EndsGroup: false, StartsSubgroup: true));

        async Task<string> ReadAsync(int count)
        {
            var read = new List<string>();
            while (read.Count < count)
            {
                // Less than the ReorderingTimeout, because the publisher says at once if it doesn't have them.
                Assert.True(await objects.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(2), Cancel));
                read.Add($"{objects.Current.Group}/{objects.Current.Id}");
            }

            return string.Join(", ", read);
        }
    }

    [Theory]
    [InlineData(22)]
    [InlineData(23)]
    public async Task Older_objects_come_even_if_the_track_ends_before_their_stream_opens(int draft)
    {
        var published = new PublishedTrack(s_name) { MaxNewestGroupSize = 1000 };
        await published.StartGroup().WriteAsync(new byte[] { 1 }, Cancel);
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync(draft);
        Task<SubscribedTrack> subscribing = subscriber.SubscribeAsync(s_name, TrackStart.CurrentGroup, cancellationToken: Cancel);
        SubscribeRequest request = await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        var room = new TaskCompletionSource();
        _publisher!.Room = room.Task;
        await request.AcceptAsync(published);

        ValueTask ending = published.DisposeAsync();
        room.SetResult();

        Assert.Equal([1], await (await subscribing).Select(item => item.Payload.Span[0]).ToArrayAsync(Cancel));
        await ending;
    }

    // A relay gets the older objects from the publisher while it already has subscribers.
    [Fact]
    public async Task Older_objects_can_come_to_a_relay_later()
    {
        var passed = new PublishedTrack(s_name, [], largest: new(5, 1)) { MaxNewestGroupSize = 1000 };
        passed.ExpectMissed();
        await passed.StartSubgroup(new(0, GroupId: 5, SubgroupId: 0, Priority: 128, HasProperties: false, EndsGroup: true, StartsSubgroup: true)).DisposeAsync();
        SubscribedTrack track = await SubscribeAsync(passed, start: TrackStart.CurrentGroup);
        Task<(ulong, ulong, int)[]> reading = track.Select(item => (item.Id, item.Subgroup, item.Payload.Length)).ToArrayAsync(Cancel).AsTask();

        passed.Keep(new(0, GroupId: 5, SubgroupId: 0, Priority: 128, HasProperties: false, EndsGroup: false, StartsSubgroup: false), objectId: 0, new byte[1], []);
        passed.Keep(new(0, GroupId: 5, SubgroupId: 3, Priority: 128, HasProperties: false, EndsGroup: false, StartsSubgroup: false), objectId: 1, new byte[2], []);
        ValueTask ending = passed.DisposeAsync(); // Which doesn't take them away from those who wait.
        passed.EndMissed();

        Assert.Equal([(0, 0, 1), (1, 3, 2)], await reading);
        Assert.True(passed.NewestGroup.HasEnd);
        await ending;
        Assert.Empty(passed.NewestGroup.Objects); // The memory isn't needed any more.
    }

    [Fact]
    public async Task Reading_can_go_on_where_it_stopped()
    {
        var published = new PublishedTrack(s_name);
        SubscribedTrack track = await SubscribeAsync(published);
        GroupWriter group = published.StartGroup();
        for (byte i = 0; i < 3; i++)
        {
            await group.WriteAsync(new[] { i }, Cancel);
        }

        await foreach (MoqtObject item in track.WithCancellation(Cancel))
        {
            Assert.Equal((0ul, 0), (item.Id, item.Payload.Span[0]));
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await track.FirstAsync(Cancel)); // One loop at a time.
            break;
        }

        Assert.Equal(1ul, (await track.FirstAsync(Cancel)).Id);
        Assert.Equal(2ul, (await track.FirstAsync(Cancel)).Id);
    }

    // Section "PUBLISH_DONE": "The Status Code indicates why the subscription ended, and whether it was an error."
    [Fact]
    public async Task Any_other_end_is_an_error_after_the_last_object()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        await SendGroupAsync(publication, 1);
        await publication.EndAsync(PublishDoneStatus.TooFarBehind, "too slow");

        (string[] objects, MoqtException error) = await ReadUntilErrorAsync(track);

        Assert.Equal(["0:01"], objects);
        Assert.Equal(0x5ul, error.ErrorCode);
        Assert.Contains("too slow", error.Message);
    }

    // Section "Termination": the publisher can close the session without ending the track.
    [Fact]
    public async Task Without_a_reason_the_end_is_an_error_too()
    {
        (SubscribedTrack track, _, MoqtSession publisher) = await SubscribeAsync();
        await publisher.DisposeAsync();

        (string[] objects, _) = await ReadUntilErrorAsync(track);

        Assert.Empty(objects);
    }

    // Section "Closing Subgroup Streams": a stream without all its objects is reset, here with DELIVERY_TIMEOUT.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Only_a_live_track_goes_on_after_a_group_that_is_cut_off(bool isLive)
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync(isLive ? Delivery.Live(TimeSpan.FromSeconds(30)) : null);
        SubgroupSender sender = publication.OpenSubgroup(1);
        await sender.WriteAsync(0, new byte[] { 1 });
        Assert.Equal(1, (await track.FirstAsync(Cancel)).Payload.Span[0]);
        Task<(string[] Objects, MoqtException Error)> reading = ReadUntilErrorAsync(track);
        sender.GiveUp();
        if (isLive)
        {
            await SendGroupAsync(publication, 2);
            await publication.EndAsync(PublishDoneStatus.TooFarBehind, "");
        }

        (string[] objects, MoqtException error) = await reading.WaitAsync(TimeSpan.FromSeconds(5), Cancel);

        Assert.Equal(isLive ? ["0:02"] : [], objects);
        Assert.Equal(isLive ? 0x5ul : 0x2ul, error.ErrorCode);
    }

    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    public async Task Large_objects_can_be_read_piece_by_piece(int draft)
    {
        var published = new PublishedTrack(s_name);
        SubscribedTrack track = await SubscribeAsync(published, draft: draft);
        Task writing = WriteAsync();
        byte[] buffer = new byte[30_000];
        var sizes = new List<(int, ulong)>();

        await foreach (SubgroupReader group in track.ReadSubgroupsAsync(Cancel))
        {
            while (await group.ReadAsync())
            {
                int size = 0;
                while (await group.ReadPayloadAsync(buffer) is > 0 and int count)
                {
                    Assert.All(buffer[..count], value => Assert.Equal(7, value));
                    size += count;
                }

                Assert.Equal((ulong)size, group.PayloadLength);
                sizes.Add((size, group.ObjectId));
            }
        }

        Assert.Equal([(1_000_000, 0), (3, 1), (1_000_000, 0), (3, 1)], sizes);
        await writing;
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await track.FirstAsync(Cancel)); // That's the other way to read it.

        async Task WriteAsync()
        {
            for (int i = 0; i < 2; i++)
            {
                await using GroupWriter group = published.StartGroup();
                await group.WriteAsync(Enumerable.Repeat((byte)7, 1_000_000).ToArray(), Cancel);
                await group.WriteAsync(new byte[] { 7, 7, 7 }, Cancel);
            }

            await published.DisposeAsync();
        }
    }

    // Section "Closing Subgroup Streams"
    [Fact]
    public async Task Only_the_reader_of_a_group_that_is_cut_off_throws()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        SubgroupSender sender = publication.OpenSubgroup(1);
        await sender.WriteAsync(0, new byte[] { 1 });
        await SendGroupAsync(publication, 2);
        await using IAsyncEnumerator<SubgroupReader> groups = track.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        Assert.True(await groups.MoveNextAsync());
        SubgroupReader first = groups.Current;
        Assert.True(await first.ReadAsync());
        sender.GiveUp();

        Assert.Equal(0x2ul, (await Assert.ThrowsAnyAsync<MoqtException>(async () => await first.ReadAsync())).ErrorCode);
        Assert.True(await groups.MoveNextAsync());
        Assert.Equal(2ul, groups.Current.Group);

        await publication.EndAsync(PublishDoneStatus.TooFarBehind, "");
        Assert.Equal(0x5ul, (await Assert.ThrowsAnyAsync<MoqtException>(async () => await groups.MoveNextAsync())).ErrorCode);
    }

    // Section "Request Cancellation and Rejection"
    [Fact]
    public async Task Disposing_of_it_ends_the_subscription_and_the_loop()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        await publication.OpenSubgroup(1).WriteAsync(0, new byte[] { 1 });
        Assert.Equal(1, (await track.FirstAsync(Cancel)).Payload.Span[0]);
        Task<List<string>> reading = ReadAllAsync(track);

        await track.DisposeAsync();

        Assert.Empty(await reading.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
        await publication.Ended.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        Assert.Empty(await ReadAllAsync(track));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Waiting_for_an_object_can_be_cancelled(bool isInGroup)
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        SubgroupSender sender = publication.OpenSubgroup(1);
        if (isInGroup)
        {
            await sender.WriteAsync(0, new byte[] { 1 });
            await track.FirstAsync(Cancel);
        }

        using var cancelled = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await track.FirstAsync(cancelled.Token));

        if (isInGroup)
        {
            await sender.WriteAsync(1, new byte[] { 2 }); // The next loop goes on with the same group.
            Assert.Equal(new(1, 1), await FirstLocationAsync());
            await sender.EndAsync();
        }

        await SendGroupAsync(publication, 2);
        Assert.Equal(new(2, 0), await FirstLocationAsync());

        async Task<Location> FirstLocationAsync() => await track.Select(item => new Location(item.Group, item.Id)).FirstAsync(Cancel);
    }

    // Section "Object Datagram"
    [Fact]
    public async Task Objects_in_datagrams_dont_wait_for_the_group_that_is_being_read()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        await using IAsyncEnumerator<MoqtObject> objects = track.GetAsyncEnumerator(Cancel);
        SubgroupSender sender = publication.OpenSubgroup(1);
        await sender.WriteAsync(0, new byte[] { 1 });
        Assert.Equal((1, 0, 1), await NextAsync());

        Assert.True(publication.TrySend(new(0, GroupId: 2, ObjectId: 5, null, new byte[] { 2 })));
        Assert.Equal((2, 5, 2), await NextAsync());
        Assert.True(publication.TrySend(new(0, GroupId: 2, ObjectId: 6, null, default, ObjectStatus.EndOfGroup))); // It isn't data.
        await Wait.UntilAsync(() => _subscription!.Unread.Datagrams == 1);
        await sender.WriteAsync(1, new byte[] { 3 });
        Assert.Equal((1, 1, 3), await NextAsync());

        int unread = _subscription!.Unread.Datagrams; // The one without data can still wait.
        Assert.True(publication.TrySend(new(0, GroupId: 3, ObjectId: 0, null, new byte[] { 4 })));
        await sender.EndAsync();
        await Wait.UntilAsync(() => _subscription.Unread.Datagrams == unread + 1);
        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        Assert.Equal((3, 0, 4), await NextAsync());
        Assert.False(await objects.MoveNextAsync());

        async Task<(int, int, int)> NextAsync()
        {
            Assert.True(await objects.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5), Cancel));
            return ((int)objects.Current.Group, (int)objects.Current.Id, objects.Current.Payload.Span[0]);
        }
    }

    // Drafts 18, 22 and 23, section "Subgroups": a publisher can split a group into streams, so that these don't wait for each other.
    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    [InlineData(23)]
    public async Task Subgroups_dont_wait_for_each_other(int draft)
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync(draft: draft);
        await using IAsyncEnumerator<MoqtObject> objects = track.GetAsyncEnumerator(Cancel);
        SubgroupSender main = publication.OpenSubgroup(1);
        SubgroupSender extra = publication.OpenSubgroup(1, subgroupId: 1);

        await main.WriteAsync(0, new byte[] { 1 });
        Assert.Equal((1, 0, 0, 1), await NextAsync(objects));
        await extra.WriteAsync(1, new byte[] { 2 });
        Assert.Equal((1, 1, 1, 2), await NextAsync(objects));
        await main.WriteAsync(2, new byte[] { 3 });
        Assert.Equal((1, 0, 2, 3), await NextAsync(objects));

        await main.EndAsync();
        await SendGroupAsync(publication, 2); // The next group doesn't wait for the part that's still open.
        Assert.Equal((2, 0, 0, 2), await NextAsync(objects));
        await extra.WriteAsync(3, new byte[] { 4 });
        await extra.EndAsync();
        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        Assert.Equal((1, 1, 3, 4), await NextAsync(objects));
        Assert.False(await objects.MoveNextAsync());
    }

    [Fact]
    public async Task A_stream_waits_for_an_earlier_one_with_the_same_subgroup_number()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        await using IAsyncEnumerator<MoqtObject> objects = track.GetAsyncEnumerator(Cancel);
        SubgroupSender first = publication.OpenSubgroup(1, subgroupId: 1);
        await first.WriteAsync(1, new byte[] { 1 });
        Assert.Equal((1, 1, 1, 1), await NextAsync(objects));

        SubgroupSender second = publication.OpenSubgroup(2, subgroupId: 1);
        await second.WriteAsync(1, new byte[] { 2 });
        await second.EndAsync();
        await Wait.UntilAsync(() => _subscription!.Unread.Subgroups == 1);
        await first.WriteAsync(3, new byte[] { 3 });
        await first.EndAsync();
        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");

        Assert.Equal((1, 1, 3, 3), await NextAsync(objects));
        Assert.Equal((2, 1, 1, 2), await NextAsync(objects));
        Assert.False(await objects.MoveNextAsync());
    }

    [Fact]
    public async Task Objects_that_are_all_there_come_in_the_tracks_order()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        SubgroupSender[] senders = [publication.OpenSubgroup(1, subgroupId: 2), publication.OpenSubgroup(1, subgroupId: 1), publication.OpenSubgroup(1)];
        for (byte i = 0; i < 9; i++)
        {
            await senders[2 - (i % 3)].WriteAsync(i, new[] { i });
        }

        foreach (SubgroupSender sender in senders)
        {
            await sender.EndAsync();
        }

        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        await _subscription!.Done.WaitAsync(Cancel);
        await Wait.UntilAsync(() => _subscription.Unread.Subgroups == 3);

        Assert.Equal(Enumerable.Range(0, 9), await track.Select(item => (int)item.Id).ToArrayAsync(Cancel));
    }

    // Section "Subgroup Header": the ID can be left out, and is then "the Object ID of the first Object transmitted in this subgroup".
    [Fact]
    public async Task Subgroups_can_be_named_after_their_first_object()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        ITransportStream[] streams = [await OpenAsync(first: 0), await OpenAsync(first: 5)];

        MoqtObject[] objects = await track.Take(2).ToArrayAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(5), Cancel);

        Assert.Equal([(0, 0), (5, 5)], objects.Select(item => ((int)item.Subgroup, (int)item.Id)).Order());
        await Task.WhenAll(streams.Select(stream => stream.WriteAsync(default, endStream: true).AsTask()));

        async Task<ITransportStream> OpenAsync(ulong first)
        {
            ITransportStream stream = await publication.OpenStreamAsync(priority: 0, Cancel);
            var writer = new MessageWriter();
            new SubgroupHeader(TrackAlias: 1, 1, SubgroupId: null, null, false, false, true).Write(writer);
            writer.WriteNumber(first);
            writer.WriteNumber(1);
            writer.WriteByte(7);
            await writer.SendAsync(stream);
            return stream;
        }
    }

    // A publisher can start many subgroups. Their objects are in memory as a whole, so they could take up many times the limit otherwise.
    [Fact]
    public async Task Objects_of_all_subgroups_share_the_limit_for_one_object()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync(options: new() { MaxObjectSize = 100 });
        await using IAsyncEnumerator<MoqtObject> objects = track.GetAsyncEnumerator(Cancel);
        ITransportStream half = await publication.OpenStreamAsync(priority: 0, Cancel);
        var writer = new MessageWriter();
        new SubgroupHeader(TrackAlias: 1, 1, 0, null, false, false, true).Write(writer);
        writer.WriteNumber(0);
        writer.WriteNumber(60);
        await writer.SendAsync(half);
        Task<bool> next = objects.MoveNextAsync().AsTask();
        await Wait.UntilAsync(() => ((InMemoryStream)half).Unread == 0);
        await half.WriteAsync(new byte[1], endStream: false);
        await Wait.UntilAsync(() => ((InMemoryStream)half).Unread == 0); // This is only read once the object has got its room.

        await publication.OpenSubgroup(1, subgroupId: 1).WriteAsync(1, new byte[60]);
        await publication.OpenSubgroup(1, subgroupId: 2).WriteAsync(2, new byte[40]);
        Assert.True(await next);
        Assert.Equal(2ul, objects.Current.Id); // There's no room for the other one yet.
        next = objects.MoveNextAsync().AsTask();
        await Task.Delay(50, Cancel);
        Assert.False(next.IsCompleted);

        await half.WriteAsync(new byte[59], endStream: true);
        Assert.True(await next.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
        Assert.Equal(0ul, objects.Current.Id);
        Assert.Equal((1, 1, 1, 0), await NextAsync(objects));
    }

    // "Data that waits for too long is skipped": a newer group only shows that for the streams with its own subgroup number.
    [Fact]
    public async Task A_live_track_skips_old_groups_in_each_subgroup()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync(Delivery.Live(TimeSpan.FromMilliseconds(300)));
        await using IAsyncEnumerator<MoqtObject> objects = track.GetAsyncEnumerator(Cancel);
        SubgroupSender main = publication.OpenSubgroup(1);
        SubgroupSender extra = publication.OpenSubgroup(1, subgroupId: 1);
        await main.WriteAsync(0, new byte[] { 1 });
        Assert.Equal((1, 0, 0, 1), await NextAsync(objects));
        await extra.WriteAsync(1, new byte[] { 2 });
        Assert.Equal((1, 1, 1, 2), await NextAsync(objects));
        InMemoryStream stopped = _publisher!.LastOpened!;

        SubgroupSender newer = publication.OpenSubgroup(2, subgroupId: 1);
        await newer.WriteAsync(1, new byte[] { 3 });
        Assert.Equal((2, 1, 1, 3), await NextAsync(objects)); // After 300 ms, because the end of the old one never came.
        Assert.True(stopped.WritingEnded.IsCompleted);

        await main.WriteAsync(2, new byte[] { 5 });
        Assert.Equal((1, 0, 2, 5), await NextAsync(objects));
    }

    // A read uses its memory again as soon as it's over, so the loop has to wait until it's told of that. If it just looks, another read can break. Each datagram makes it look.
    [Fact]
    public async Task Datagrams_dont_disturb_the_read_of_a_stream()
    {
        const int Count = 100_000;
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        SubgroupSender sender = publication.OpenSubgroup(1);
        await sender.WriteAsync(0, new byte[1]);
        Task<int> reading = Task.Run(() => track.Where(item => item.Group == 1).Take(Count).CountAsync(Cancel).AsTask(), Cancel);
        using var stop = new CancellationTokenSource();
        var disturbing = Task.Run(() =>
        {
            for (ulong i = 0; !stop.IsCancellationRequested; i++)
            {
                publication.TrySend(new(0, GroupId: 2, i, null, new byte[1]));
                Thread.SpinWait(20);
            }
        }, Cancel);

        var writing = Task.Run(async () =>
        {
            for (int i = 1; i < Count; i++)
            {
                await sender.WriteAsync((ulong)i, new byte[1]);
                Thread.SpinWait(i % 100);
            }
        }, Cancel);

        try
        {
            Assert.Equal(Count, await reading.WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        }
        finally
        {
            await stop.CancelAsync();
            await disturbing;
        }

        await writing;
    }

    // Section "Object Status": these say something about the group or the track, and aren't data.
    [Fact]
    public async Task Objects_with_another_status_are_left_out()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        SubgroupSender sender = publication.OpenSubgroup(1);
        await sender.WriteAsync(0, new byte[] { 1 });
        await sender.WriteAsync(1, default, ObjectStatus.EndOfGroup);
        await sender.EndAsync();
        await SendGroupAsync(publication, 2);
        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");

        Assert.Equal(["0:01", "0:02"], await ReadAllAsync(track));
    }

    [Fact]
    public async Task Datagrams_and_groups_take_turns_when_both_wait()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        for (byte i = 0; i < 4; i++)
        {
            Assert.True(publication.TrySend(new(0, GroupId: 7, ObjectId: i, null, new[] { i })));
        }

        await SendGroupAsync(publication, 1);
        await SendGroupAsync(publication, 2);
        await Wait.UntilAsync(() => _subscription!.Unread == (2, 4));
        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        await _subscription!.Done.WaitAsync(Cancel);

        int[] groups = await track.Select(item => (int)item.Group).ToArrayAsync(Cancel);
        Assert.Equal([7, 1, 7, 2, 7, 7], groups);
    }

    [Fact]
    public async Task Memory_is_used_again_for_each_object()
    {
        var published = new PublishedTrack(s_name);
        SubscribedTrack track = await SubscribeAsync(published);
        GroupWriter group = published.StartGroup();
        byte[] payload = new byte[20]; // Few enough bytes for all of them to be on their way at once.
        for (int i = 0; i < 1100; i++)
        {
            BinaryPrimitives.WriteInt32BigEndian(payload, i);
            await group.WriteAsync(payload, Cancel);
        }

        await Wait.UntilAsync(() => _publisher!.LastOpened!.Written >= 1100 * (2 + payload.Length)); // Then the loop never has to wait, and all of it runs on this thread.
        int count = 0;
        long sum = 0;
        long before = 0;
        await foreach (MoqtObject item in track)
        {
            sum += BinaryPrimitives.ReadInt32BigEndian(item.Payload.Span);
            before = ++count == 100 ? GC.GetAllocatedBytesForCurrentThread() : before;
            if (count == 1100)
            {
                break;
            }
        }

        Allocations.AssertNoneSince(before);
        Assert.Equal(1100 * 1099 / 2, sum);
    }

    // The length is only what the other side claims, so it doesn't get that much memory.
    [Fact]
    public async Task An_object_can_be_large_but_not_huge()
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync();
        SubgroupSender sender = publication.OpenSubgroup(1);
        byte[] payload = new byte[1_000_000];
        payload[^1] = 7;
        _ = sender.WriteAsync(0, payload).AsTask();
        Assert.Equal((payload.Length, 7), ((await track.FirstAsync(Cancel)) is var item ? (item.Payload.Length, item.Payload.Span[^1]) : default));

        ITransportStream stream = await publication.OpenStreamAsync(priority: 0, Cancel);
        var writer = new MessageWriter();
        new SubgroupHeader(TrackAlias: 1, 2, 0, null, false, false, true).Write(writer);
        writer.WriteNumber(0);
        writer.WriteNumber(1ul << 40);
        await writer.SendAsync(stream);
        await sender.EndAsync();
        await Assert.ThrowsAsync<MoqtException>(async () => await track.FirstAsync(Cancel));
    }

    [Theory]
    [InlineData(99, false)]
    [InlineData(100, true)]
    public async Task An_application_can_choose_the_largest_object_that_it_takes(int limit, bool isTaken)
    {
        (SubscribedTrack track, Publication publication, _) = await SubscribeAsync(options: new() { MaxObjectSize = limit });
        SubgroupSender sender = publication.OpenSubgroup(1);
        await sender.WriteAsync(0, new byte[100]);

        Exception? error = await Record.ExceptionAsync(() => track.FirstAsync(Cancel).AsTask());

        Assert.Equal(isTaken, error is null);
        Assert.True(error is null or MoqtException);
    }

    private async Task<SubscribedTrack> SubscribeAsync(PublishedTrack published, Delivery? delivery = null, int draft = 22, TrackStart start = TrackStart.NextObject)
    {
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync(draft);
        Task<SubscribedTrack> subscribing = subscriber.SubscribeAsync(published.Name, start, delivery, Cancel);
        SubscribeRequest request = await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        await request.AcceptAsync(published);
        return await subscribing;
    }

    private async Task<(SubscribedTrack Track, Publication Publication, MoqtSession Publisher)> SubscribeAsync(Delivery? delivery = null, MoqtOptions? options = null, int draft = 22)
    {
        (MoqtSession publisher, MoqtSession subscriber) = await ConnectAsync(draft, options);
        Task<Subscription> subscribing = subscriber.RequestTrackAsync(s_name, (delivery ?? Delivery.Complete).ToParameters(), Cancel);
        Publication publication = await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(), []);
        _subscription = await subscribing;
        return (new(_subscription), publication, publisher);
    }

    private async Task<(MoqtSession Publisher, MoqtSession Subscriber)> ConnectAsync(int draft, MoqtOptions? options = null)
    {
        (InMemoryConnection client, _publisher) = InMemoryConnection.CreatePair(draft);
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel, options);
        MoqtSession accepted = await MoqtSession.StartAsync(_publisher, isServer: true, new(), Cancel);
        return (accepted, await connecting);
    }

    private static async Task<(int Group, int Subgroup, int Id, int Payload)> NextAsync(IAsyncEnumerator<MoqtObject> objects)
    {
        Assert.True(await objects.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5), Cancel));
        MoqtObject item = objects.Current;
        return ((int)item.Group, (int)item.Subgroup, (int)item.Id, item.Payload.Span[0]);
    }

    private static async Task SendGroupAsync(Publication publication, byte group)
    {
        SubgroupSender sender = publication.OpenSubgroup(group);
        await sender.WriteAsync(0, new[] { group });
        await sender.EndAsync();
    }

    private static async Task<List<string>> ReadAllAsync(SubscribedTrack track) =>
        await track.Select(item => $"{item.Id}:{Convert.ToHexString(item.Payload.Span)}").ToListAsync(Cancel);

    private static async Task<(string[] Objects, MoqtException Error)> ReadUntilErrorAsync(SubscribedTrack track)
    {
        var objects = new List<string>();
        MoqtException error = await Assert.ThrowsAsync<MoqtException>(
            async () =>
            {
                await foreach (MoqtObject item in track.WithCancellation(Cancel))
                {
                    objects.Add($"{item.Id}:{Convert.ToHexString(item.Payload.Span)}");
                }
            }).WaitAsync(TimeSpan.FromSeconds(8), Cancel);
        return ([.. objects], error);
    }
}
