namespace MoQT.NET.Tests;

// Draft 18, section "Joining Fetches", and drafts 22 and 23, sections "Joining an Ongoing Track" and "Fill Semantics". The publisher is played by hand. Its newest group is 5, which has had two objects.
public class JoiningTests
{
    private const string Fill = "0500"; // For request 0.
    private const string Older = "1f0503008001aa" + "118001ab"; // Objects 0 and 1 of group 5, in subgroup 3.

    private const string FetchHeader = "0502"; // For request 2.
    private const string FetchOk = "00" + "0502" + "00"; // Up to object 1 of group 5.

    private static readonly TimeSpan s_reorderingTimeout = new MoqtOptions().ReorderingTimeout;
    private static readonly TimeSpan s_maxAge = TimeSpan.FromSeconds(1);

    private readonly TestClock _time = new();
    private InMemoryConnection _here = null!;
    private InMemoryConnection _publisher = null!;
    private ITransportStream _control = null!;
    private ITransportStream _request = null!;
    private MoqtSession _session = null!;

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // "To join a Track at the current Group, the subscriber sends a SUBSCRIBE with a Location Filter that starts at the Next Object and a FILL_PARAMETERS
    // parameter [...] whose Location filter has StartGroup=1". The streams can come in any order.
    [Theory]
    [InlineData(22, false, false)]
    [InlineData(22, true, true)]
    [InlineData(23, false, true)]
    [InlineData(23, true, false)]
    public async Task The_older_part_of_the_group_comes_first(int draft, bool isLive, bool isLate)
    {
        SubscribedTrack track = await JoinAsync(draft, isLive);
        if (!isLate)
        {
            await OpenAsync(Fill + Older, endStream: true);
        }

        await OpenAsync(Live(group: 5, id: 2, "ac"), endStream: true);
        await Wait.UntilAsync(() => track.Subscription.Unread.Subgroups == 1); // Otherwise the next one can overtake it.
        await OpenAsync(Live(group: 6, id: 0, "ba"), endStream: true);
        await Wait.UntilAsync(() => track.Subscription.Unread.Subgroups == 2);
        Task<List<string>> reading = ReadAllAsync(track);
        if (isLate)
        {
            await OpenAsync(Fill + Older, endStream: true);
        }

        await EndTrackAsync(draft, streams: 3);

        Assert.Equal(["5/0 AA", "5/1 AB", "5/2 AC", "6/0 BA"], await reading.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
    }

    // Nobody could use the rest of the group. "The publisher signals a fill failure by resetting the stream", and a reset can overtake its header.
    [Theory]
    [InlineData("", false)]
    [InlineData(Fill, true)]
    [InlineData(Fill + "820c0500" + "108001ab", false)] // The first object is unknown.
    [InlineData(Fill, false)] // It ends without any.
    [InlineData(null, false)] // It never comes.
    public async Task Without_its_beginning_a_group_is_passed_over(string? fill, bool isReset)
    {
        foreach (bool isLive in (bool[])[false, true])
        {
            SubscribedTrack track = await JoinAsync(draft: 22, isLive);
            ITransportStream rest = await OpenAsync(Live(group: 5, id: 2, "ac"));
            Task<List<string>> reading = ReadAllAsync(track);
            if (fill is not null)
            {
                ITransportStream stream = await OpenAsync(fill, endStream: fill == Fill && !isReset);
                if (isReset || fill == "")
                {
                    await Wait.UntilAsync(() => ((InMemoryStream)stream).Unread == 0);
                    stream.Reset(0);
                }
                else
                {
                    await AssertStoppedAsync(stream);
                }
            }

            if (fill is null or "")
            {
                await _time.WaitForTimerAsync(s_reorderingTimeout);
                _time.Advance(s_reorderingTimeout);
            }

            await AssertStoppedAsync(rest);
            await AssertStoppedAsync(await OpenAsync(Live(group: 5, id: 3, "ad")));
            await OpenAsync(Live(group: 6, id: 0, "ba"), endStream: true);
            await EndTrackAsync(draft: 22, streams: fill is null or "" ? 3 : 4);

            Assert.Equal(["6/0 BA"], await reading.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
        }
    }

    // A fetch has a stream for its answer and one for the objects, and "can come at any time relative to object delivery".
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Draft_18_asks_with_a_fetch(bool isAnsweredFirst)
    {
        SubscribedTrack track = await JoinAsync(draft: 18, isLive: false);
        ITransportStream fetch = await AcceptFetchAsync();
        if (isAnsweredFirst)
        {
            await SendAsync(fetch, 0x18, FetchOk, draft: 18);
        }

        Task<List<string>> reading = ReadAllAsync(track);
        ITransportStream older = await OpenAsync(FetchHeader + Older, endStream: true);
        await EndTrackAsync(draft: 18, streams: 1); // This one doesn't count.
        await Wait.UntilAsync(() => ((InMemoryStream)older).Unread == 0 && ((InMemoryStream)_request).Unread == 0);
        await OpenAsync(Live(group: 5, id: 2, "ac"), endStream: true);

        Assert.Equal(["5/0 AA", "5/1 AB", "5/2 AC"], await reading.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
        if (!isAnsweredFirst)
        {
            await SendAsync(fetch, 0x18, FetchOk, draft: 18);
        }

        await fetch.WriteAsync(default, endStream: true);
        Assert.Equal(0, await fetch.ReadAsync(new byte[1])); // Section "Graceful Request Stream Closure": then this side ends it too.
    }

    [Theory]
    [InlineData(0x05, "1100" + "00", false)] // INVALID_RANGE
    [InlineData(0x18, FetchOk, true)] // The stream never comes.
    public async Task Draft_18_can_refuse_the_older_part(byte answer, string body, bool takesTooLong)
    {
        SubscribedTrack track = await JoinAsync(draft: 18, isLive: false);
        ITransportStream fetch = await AcceptFetchAsync();

        await SendAsync(fetch, answer, body, draft: 18, endStream: !takesTooLong);
        if (takesTooLong)
        {
            await Wait.UntilAsync(() => ((InMemoryStream)fetch).Unread == 0);
            fetch.Reset(0); // Which is only about this request.
        }

        await OpenAsync(Live(group: 5, id: 2, "ac"), endStream: true);
        await OpenAsync(Live(group: 6, id: 0, "ba"), endStream: true);
        await Wait.UntilAsync(() => track.Subscription.Unread.Subgroups > 0);
        Task<string> next = NextAsync(track);
        await Wait.UntilAsync(() =>
        {
            _time.Advance(takesTooLong ? s_reorderingTimeout : TimeSpan.Zero);
            return next.IsCompleted;
        });

        Assert.Equal("6/0 BA", await next);
        Assert.False(_publisher.Closed.IsCompleted);
    }

    [Fact]
    public async Task Leaving_gives_up_on_a_fetch()
    {
        SubscribedTrack track = await JoinAsync(draft: 18, isLive: false);
        ITransportStream fetch = await AcceptFetchAsync();

        await track.DisposeAsync();

        await AssertStoppedAsync(fetch);
    }

    [Fact]
    public async Task A_fetch_has_nothing_after_its_answer()
    {
        await JoinAsync(draft: 18, isLive: false);

        ITransportStream fetch = await AcceptFetchAsync();
        await SendAsync(fetch, 0x18, FetchOk, draft: 18);
        await SendAsync(fetch, 0x18, FetchOk, draft: 18);

        Assert.Equal(0x3ul, (await _publisher.Closed.WaitAsync(TimeSpan.FromSeconds(5), Cancel)).ErrorCode);
    }

    [Fact]
    public async Task A_track_without_objects_has_nothing_to_wait_for()
    {
        SubscribedTrack track = await JoinAsync(draft: 22, isLive: false, largest: "00");
        await OpenAsync(Live(group: 0, id: 0, "aa"), endStream: true);

        Assert.Equal("0/0 AA", await NextAsync(track));
    }

    [Fact]
    public async Task Leaving_doesnt_wait_for_the_older_part()
    {
        SubscribedTrack track = await JoinAsync(draft: 22, isLive: false);
        Task<List<string>> reading = ReadAllAsync(track);

        await track.DisposeAsync();

        Assert.Empty(await reading.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
        await AssertStoppedAsync(await OpenAsync(Fill + Older));
    }

    // Draft 18 doesn't count this stream, and a publisher of the others may not either.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_track_can_end_before_the_older_part_comes(bool sideBySide)
    {
        SubscribedTrack track = await JoinAsync(draft: 22, isLive: false);
        Task<string> first = sideBySide ? ReadFirstPartAsync() : NextAsync(track);
        await EndTrackAsync(draft: 22, streams: 0);
        await Wait.UntilAsync(() => track.Subscription.IsComplete);

        await OpenAsync(Fill + "808c0500" + "108001aa", endStream: true); // Object 0 doesn't exist.

        Assert.Equal("5/1 AA", await first);

        async Task<string> ReadFirstPartAsync()
        {
            SubgroupReader part = await track.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(5), Cancel);
            Assert.True(await part.ReadAsync());
            return $"{part.Group}/{part.ObjectId} AA";
        }
    }

    [Fact]
    public async Task The_connection_can_end_before_the_older_part_comes()
    {
        SubscribedTrack track = await JoinAsync(draft: 22, isLive: false);
        Task<List<string>> reading = ReadAllAsync(track);

        await _publisher.CloseAsync(0);

        await Assert.ThrowsAsync<MoqtException>(() => reading.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
    }

    // Nobody reads the stream then.
    [Theory]
    [InlineData(0x05, "1000" + "00")]
    [InlineData(0x04, "0700")] // It says that it has had no objects.
    public async Task The_older_part_can_come_before_another_answer(byte answer, string body)
    {
        Task subscribing = await StartAsync(draft: 22, isLive: false);
        ITransportStream fill = await OpenAsync(Fill + Older);
        await Wait.UntilAsync(() => ((InMemoryStream)fill).Unread == 0);

        await SendAsync(_request, answer, body, draft: 22);

        await Task.WhenAny(subscribing);
        await AssertStoppedAsync(fill);
    }

    // It never gets a number, and 0 is that of the first one.
    [Fact]
    public async Task A_request_that_cant_start_doesnt_get_in_the_way()
    {
        Task<SubscribedTrack> subscribing = await StartAsync(draft: 22, isLive: false);
        await SendAsync(_control, 0x10, "0000", draft: 22);
        await _session.Goaway.WaitAsync(Cancel);
        await Assert.ThrowsAsync<RequestException>(() => _session.RequestTrackAsync(new(["a"], "c"), new(), Cancel));
        await OpenAsync(Fill + Older, endStream: true);
        await SendAsync(_request, 0x04, "07" + "01" + "090501", draft: 22);

        Assert.Equal("5/0 AA", await NextAsync(await subscribing));
    }

    // The application has seen the beginning. Only a live track goes on without the rest, as after any group that was cut off.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task The_older_part_can_be_cut_off(bool isLive, bool isReset)
    {
        SubscribedTrack track = await JoinAsync(draft: 22, isLive);
        ITransportStream fill = await OpenAsync(Fill + "1c05008001aa" + (isReset ? "" : "810c0501"));
        await OpenAsync(Live(group: 5, id: 2, "ac"), endStream: true);
        await OpenAsync(Live(group: 6, id: 0, "ba"), endStream: true);
        await using IAsyncEnumerator<MoqtObject> objects = track.GetAsyncEnumerator(Cancel);
        Assert.True(await objects.MoveNextAsync());
        Assert.Equal("5/0 AA", Describe(objects.Current));

        Task<bool> next = objects.MoveNextAsync().AsTask();
        if (isReset)
        {
            fill.Reset(0);
        }
        else
        {
            await AssertStoppedAsync(fill);
        }

        if (isLive)
        {
            Assert.True(await next.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
            Assert.Equal("6/0 BA", Describe(objects.Current));
        }
        else
        {
            Assert.Contains("missing", (await Assert.ThrowsAsync<MoqtException>(() => next.WaitAsync(TimeSpan.FromSeconds(5), Cancel))).Message, StringComparison.Ordinal);
        }
    }

    // Section "Delivery Timeouts and Data Reliability". On a complete track, nothing is given up.
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task A_live_track_goes_on_when_the_older_part_takes_too_long(bool isLive, bool hasCome)
    {
        SubscribedTrack track = await JoinAsync(draft: 22, isLive);
        string older = isLive ? "1f0503008001aa" : "1c05008001aa"; // On the live one, the others have another subgroup, so they're only in its way because they're newer.
        ITransportStream? fill = hasCome ? await OpenAsync(Fill + older) : null;
        string? first = hasCome ? await NextAsync(track) : null;
        Task<string> next = NextAsync(track);
        await OpenAsync(Live(group: 6, id: 0, "ba"), endStream: true);
        await Wait.UntilAsync(() => track.Subscription.Unread.Subgroups == 1);

        _time.Advance(s_maxAge / 2);
        Assert.False(next.IsCompleted);
        _time.Advance(s_maxAge);

        fill ??= await OpenAsync(Fill + older);
        if (isLive)
        {
            await AssertStoppedAsync(fill);
        }
        else
        {
            await fill.WriteAsync(Convert.FromHexString("108001ab"), endStream: true);
        }

        Assert.Equal((isLive, hasCome) switch { (true, _) => "6/0 BA", (_, true) => "5/1 AB", _ => "5/0 AA" }, await next);
        Assert.Equal(hasCome ? "5/0 AA" : null, first);
    }

    [Fact]
    public async Task A_group_that_was_given_up_stays_away_when_its_older_part_fails_later()
    {
        SubscribedTrack track = await JoinAsync(draft: 22, isLive: true);
        Task<string> next = NextAsync(track);
        await OpenAsync(Live(group: 6, id: 0, "ba"), endStream: true);
        await Wait.UntilAsync(() => track.Subscription.Unread.Subgroups == 1);
        _time.Advance(s_maxAge * 1.5);
        Assert.Equal("6/0 BA", await next);

        track.Subscription.AddMissed(null); // As the session does when the publisher cuts it off.

        await AssertStoppedAsync(await OpenAsync(Live(group: 5, id: 2, "ac")));
    }

    // An application that takes its time still reads the track, so the rest of it has to stay.
    [Fact]
    public async Task The_rest_stays_while_the_older_part_is_being_read()
    {
        SubscribedTrack track = await JoinAsync(draft: 22, isLive: true);
        await OpenAsync(Live(group: 5, id: 2, "ac"), endStream: true);
        await OpenAsync(Fill + Older, endStream: true);
        List<string> objects = [];
        await foreach (MoqtObject item in track.WithCancellation(Cancel))
        {
            objects.Add(Describe(item));
            if (objects.Count == 3)
            {
                break;
            }

            _time.Advance(new MoqtOptions().UnreadTrackTimeout * 2);
        }

        Assert.Equal(["5/0 AA", "5/1 AB", "5/2 AC"], objects);
    }

    [Fact]
    public async Task The_older_part_can_be_read_side_by_side_with_the_rest()
    {
        SubscribedTrack track = await JoinAsync(draft: 22, isLive: false);
        await OpenAsync(Live(group: 5, id: 2, "ac"), endStream: true);
        await using IAsyncEnumerator<SubgroupReader> parts = track.ReadSubgroupsAsync(Cancel).GetAsyncEnumerator(Cancel);
        Task<bool> next = parts.MoveNextAsync().AsTask();
        await Wait.UntilAsync(() => track.Subscription.Unread.Subgroups == 1);
        Assert.False(next.IsCompleted);
        await OpenAsync(Fill + Older, endStream: true);

        Assert.True(await next.WaitAsync(TimeSpan.FromSeconds(5), Cancel));
        SubgroupReader older = parts.Current;
        Assert.Equal(5ul, older.Group);
        Assert.True(await parts.MoveNextAsync());
        Assert.True(await parts.Current.ReadAsync());
        Assert.Equal((5ul, 2ul), (parts.Current.Group, parts.Current.ObjectId));
        Assert.True(await older.ReadAsync());
        Assert.Equal((5ul, 0ul), (older.Group, older.ObjectId));
    }

    /// <summary>Waits until this side has stopped reading the stream.</summary>
    private static async Task AssertStoppedAsync(ITransportStream stream) =>
        await stream.WritingEnded.WaitAsync(TimeSpan.FromSeconds(5), Cancel);

    private static string Live(int group, int id, string payload) => $"3007{group:x2}{id:x2}01{payload}";

    private static async Task<string> NextAsync(SubscribedTrack track) => Describe(await track.FirstAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(5), Cancel));

    private static async Task<List<string>> ReadAllAsync(SubscribedTrack track) => await track.Select(Describe).ToListAsync(Cancel);

    private static string Describe(MoqtObject item) => $"{item.Group}/{item.Id} {Convert.ToHexString(item.Payload.Span)}";

    /// <summary>Subscribes, and answers with the largest object of the track.</summary>
    private async Task<SubscribedTrack> JoinAsync(int draft, bool isLive, string largest = "01" + "090501")
    {
        Task<SubscribedTrack> subscribing = await StartAsync(draft, isLive);
        await SendAsync(_request, 0x04, "07" + largest, draft);
        return await subscribing;
    }

    private async Task<Task<SubscribedTrack>> StartAsync(int draft, bool isLive)
    {
        (_here, _publisher) = InMemoryConnection.CreatePair(draft);
        Task<MoqtSession> starting = MoqtSession.StartAsync(_here, isServer: false, new(), Cancel, new() { Time = _time });
        await _publisher.AcceptStreamAsync(Cancel); // The control stream.
        _control = await OpenAsync(draft == 23 ? "af0000" : "af000000");
        _session = await starting;
        Task<SubscribedTrack> subscribing = _session.SubscribeAsync(new(["a"], "b"), TrackStart.CurrentGroup, isLive ? Delivery.Live(s_maxAge) : Delivery.Complete, Cancel);
        _request = await _publisher.AcceptStreamAsync(Cancel);
        byte[] bytes = new byte[100];
        string subscribe = Convert.ToHexStringLower(bytes.AsSpan(0, await _request.ReadAsync(bytes)));
        Assert.EndsWith(draft == 18 ? "21" + "01" + "02" : "05" + "02" + (draft == 23 ? "" : "04") + "01" + "210101", subscribe, StringComparison.Ordinal);
        return subscribing;
    }

    private async Task<ITransportStream> AcceptFetchAsync()
    {
        ITransportStream fetch = await _publisher.AcceptStreamAsync(Cancel);
        byte[] bytes = new byte[100];
        int length = await fetch.ReadAsync(bytes);
        Assert.Equal("16" + "0005" + "02" + "02" + "00" + "00" + "00", Convert.ToHexStringLower(bytes.AsSpan(0, length))); // Relative to request 0, 0 groups back.
        return fetch;
    }

    private Task EndTrackAsync(int draft, int streams) => SendAsync(_request, 0x0b, $"02{streams:x2}00", draft, endStream: true);

    private static async Task SendAsync(ITransportStream stream, byte type, string body, int draft, bool endStream = false) =>
        await stream.WriteAsync(Convert.FromHexString($"{type:x2}{(draft == 23 ? "" : "00")}{body.Length / 2:x2}{body}"), endStream);

    private async Task<ITransportStream> OpenAsync(string bytes, bool endStream = false)
    {
        ITransportStream stream = await _publisher.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream);
        return stream;
    }
}
