namespace MoQT.NET.Tests;

// Drafts 22 and 23, sections "Joining an Ongoing Track" and "Fill Semantics". The publisher is played by hand. Its newest group is 5, which has had two objects.
public class JoiningTests
{
    private const string Fill = "0500"; // For request 0.
    private const string Older = "1f0503008001aa" + "118001ab"; // Objects 0 and 1 of group 5, in subgroup 3.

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
        Task<Subscription> subscribing = await StartAsync(draft: 22, isLive: false);
        await SendAsync(_control, 0x10, "0000", draft: 22);
        await _session.Goaway.WaitAsync(Cancel);
        await Assert.ThrowsAsync<RequestException>(() => _session.RequestTrackAsync(new(["a"], "c"), new(), Cancel));
        await OpenAsync(Fill + Older, endStream: true);
        await SendAsync(_request, 0x04, "07" + "01" + "090501", draft: 22);

        Assert.Equal("5/0 AA", await NextAsync(new(await subscribing)));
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
        Task<Subscription> subscribing = await StartAsync(draft, isLive);
        await SendAsync(_request, 0x04, "07" + largest, draft);
        return new(await subscribing);
    }

    private async Task<Task<Subscription>> StartAsync(int draft, bool isLive)
    {
        (_here, _publisher) = InMemoryConnection.CreatePair(draft);
        Task<MoqtSession> starting = MoqtSession.StartAsync(_here, isServer: false, new(), Cancel, new() { Time = _time });
        await _publisher.AcceptStreamAsync(Cancel); // The control stream.
        _control = await OpenAsync(draft == 23 ? "af0000" : "af000000");
        MessageParameters wishes = (isLive ? Delivery.Live(s_maxAge) : Delivery.Complete).ToParameters();
        wishes.Filter = new(LocationFilterType.NextObject);
        wishes.Fill = new() { Filter = new(LocationFilterType.RelativeStart, new(1, 0)) };
        Task<Subscription> subscribing = (_session = await starting).RequestTrackAsync(new(["a"], "b"), wishes, Cancel);
        _request = await _publisher.AcceptStreamAsync(Cancel);
        byte[] bytes = new byte[100];
        string subscribe = Convert.ToHexStringLower(bytes.AsSpan(0, await _request.ReadAsync(bytes)));
        Assert.EndsWith("05" + "02" + (draft == 23 ? "" : "04") + "01" + "210101", subscribe, StringComparison.Ordinal);
        return subscribing;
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
