using System.Threading.Channels;
using Microsoft.Extensions.Time.Testing;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Subscriptions", unless a test names another one. The publisher is the server here.
public class PublicationTests
{
    private const string Setup = "af000000";
    private const string Track = "010161" + "0162"; // a--b

    private static readonly TrackName s_track = new(["a"], "b");

    private readonly FakeTimeProvider _time = new();
    private InMemoryConnection _client;
    private InMemoryConnection _server;
    private MoqtSession? _session;

    public PublicationTests() => (_client, _server) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_subscriber_gets_an_answer_and_an_end()
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        MoqtSession server = await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel);
        MoqtSession client = await connecting;

        for (ulong alias = 1; alias <= 2; alias++)
        {
            Task<Subscription> subscribing = client.RequestTrackAsync(s_track, new() { SubscriberPriority = 9 }, Cancel);
            SubscribeRequest request = await server.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
            Assert.Equal((s_track, (byte?)9), (request.Message.Track, request.Message.Parameters.SubscriberPriority));

            Publication publication = await request.AcceptAsync(new() { LargestObject = new(4, 2) }, properties: [0x0e, 0x05]);
            Subscription subscription = await subscribing;
            Assert.Equal(alias, subscription.Answer.TrackAlias);
            Assert.Equal(new Location(4, 2), subscription.Answer.Parameters.LargestObject);
            Assert.Equal([0x0e, 0x05], subscription.Answer.Properties);

            await publication.EndAsync(PublishDoneStatus.TrackEnded, "end");
            Assert.Equal("end", (await subscription.Done.WaitAsync(Cancel))?.Reason);
        }

        await client.CloseAsync();
        Assert.Equal(0, await server.ReadRequestsAsync(Cancel).CountAsync(Cancel));
    }

    [Fact]
    public async Task A_request_can_be_turned_down()
    {
        MoqtSession session = await StartAsync();
        ITransportStream stream = await OpenAsync("030007" + "00" + Track + "00");

        await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).RejectAsync(RequestError.DoesNotExist, "no");

        Assert.Equal("050005" + "1000" + "026e6f", await ReadAsync(stream, count: 8));
        Assert.Equal("", await ReadAsync(stream, count: 1));
    }

    [Theory]
    [InlineData("03000c" + "00" + Track + "01" + "2503000005", "36")] // Section "Range Filters": INVALID_FILTER.
    [InlineData("03000e" + "00" + "01082e73657373696f6e" + "0162" + "00", "10")] // Section "Session-Level Tracks and Namespaces": DOES_NOT_EXIST.
    public async Task Some_requests_never_reach_the_application(string bytes, string code)
    {
        MoqtSession session = await StartAsync();

        ITransportStream stream = await OpenAsync(bytes);

        Assert.StartsWith("05", await ReadAsync(stream, count: 3));
        Assert.Equal(code, await ReadAsync(stream, count: 1));
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Session-Level Tracks and Namespaces": DOES_NOT_EXIST for requests of any type, and NOT_SUPPORTED for other names.
    // Only a FETCH of draft 18 starts with a type of its own, which is 1 if it names a track.
    [Theory]
    [InlineData(22, "06", "", "00")] // PUBLISH_NAMESPACE
    [InlineData(22, "50", "", "00")] // SUBSCRIBE_NAMESPACE
    [InlineData(22, "51", "", "00")] // SUBSCRIBE_TRACKS
    [InlineData(22, "0d", "", "0162" + "00")] // TRACK_STATUS
    [InlineData(22, "16", "", "0162" + "00")] // FETCH
    [InlineData(18, "16", "01", "0162" + "00000000" + "00")]
    public async Task Requests_that_arent_supported_are_turned_down(int draft, string type, string before, string after)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        MoqtSession session = await StartAsync();

        foreach ((string id, string name, string code) in new[] { ("00", "01082e73657373696f6e", "10"), ("02", "010161", "03"), ("04", "00", "03") })
        {
            string body = id + before + name + after;
            ITransportStream stream = await OpenAsync($"{type}{body.Length / 2:x4}{body}");
            Assert.StartsWith("05", await ReadAsync(stream, count: 3));
            Assert.Equal(code, await ReadAsync(stream, count: 1));
        }

        Assert.False(session.Closed.IsCompleted);
    }

    // Draft 18: "an endpoint can have at most one subscription to a Track acting as the publisher". DUPLICATE_SUBSCRIPTION is 0x19.
    // Draft 22: an endpoint "MAY have multiple concurrent subscriptions to the same Track".
    [Theory]
    [InlineData(18, "asked", "reject")]
    [InlineData(18, "asked", "cancel")]
    [InlineData(18, "accepted", "cancel")]
    [InlineData(18, "accepted", "end")]
    [InlineData(18, "offered", "refuse")]
    [InlineData(22, "accepted", null)]
    public async Task A_track_has_one_subscription_at_a_time_in_draft_18(int draft, string first, string? end)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        MoqtSession session = await StartAsync();
        await _client.AcceptStreamAsync(Cancel); // The control stream.
        Task<Publication> publishing = Task.FromResult<Publication>(null!);
        SubscribeRequest? asked = null;
        ITransportStream stream;
        if (first == "offered")
        {
            publishing = session.PublishAsync(s_track, new(), properties: [], Cancel);
            stream = await _client.AcceptStreamAsync(Cancel);
        }
        else
        {
            stream = await OpenAsync("030007" + "00" + Track + "00");
            asked = await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
            publishing = first == "accepted" ? asked.AcceptAsync(new(), properties: []) : publishing;
        }

        ITransportStream second = await OpenAsync("030007" + "02" + Track + "00");
        if (end is null)
        {
            await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
            return;
        }

        Assert.StartsWith("05", await ReadAsync(second, count: 3));
        Assert.Equal("19", await ReadAsync(second, count: 1));
        RequestException error = await Assert.ThrowsAsync<RequestException>(() => session.PublishAsync(s_track, new(), properties: [], Cancel));
        Assert.Equal(RequestError.DuplicateSubscription, error.Error);

        switch (end)
        {
            case "reject":
                await asked!.RejectAsync(RequestError.DoesNotExist, "no");
                break;
            case "cancel":
                stream.StopReading((ulong)StreamError.Cancelled);
                break;
            case "end":
                await (await publishing).EndAsync(PublishDoneStatus.TrackEnded, "");
                break;
            case "refuse":
                await SendAsync(stream, "050003" + "200000");
                await Assert.ThrowsAsync<RequestException>(() => publishing);
                break;
        }

        Task<SubscribeRequest> next = session.ReadRequestsAsync(Cancel).FirstAsync(Cancel).AsTask();
        for (int id = 4; !next.IsCompleted; id += 2) // Nothing tells when the session has noticed the end, so it can still refuse some.
        {
            Task<string> refusal = ReadAsync(await OpenAsync("030007" + $"{id:x2}" + Track + "00"), count: 1);
            await Task.WhenAny(next, refusal);
            await Task.WhenAny(next, Task.Delay(id, Cancel));
        }

        await next;
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Request ID": "increments its Request ID by 2 for each new request", and one that isn't sent is no request.
    [Fact]
    public async Task An_offer_that_isnt_sent_takes_no_number()
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft: 18);
        MoqtSession session = await StartAsync();
        await _client.AcceptStreamAsync(Cancel); // The control stream.
        _ = session.PublishAsync(s_track, new(), properties: [], Cancel);
        Assert.Equal("01", (await ReadAsync(await _client.AcceptStreamAsync(Cancel), count: 100))[6..8]);
        await Assert.ThrowsAsync<RequestException>(() => session.PublishAsync(s_track, new(), properties: [], Cancel));

        _ = session.PublishAsync(new(["a"], "c"), new(), properties: [], Cancel);

        Assert.Equal("03", (await ReadAsync(await _client.AcceptStreamAsync(Cancel), count: 100))[6..8]);
    }

    // Section "Request ID": a client's are even, and none can be there twice. INVALID_REQUEST_ID is 0x4.
    [Theory]
    [InlineData(null, "00", "02", "04")]
    [InlineData(null, "04", "02", "00")]
    [InlineData(0x4ul, "01")]
    [InlineData(0x4ul, "00", "00")]
    [InlineData(0x4ul, "02", "02")]
    public async Task Each_request_needs_a_new_number(ulong? code, params string[] ids)
    {
        MoqtSession session = await StartAsync();

        foreach (string id in ids)
        {
            await OpenAsync("030007" + id + Track + "00");
        }

        int count = await session.ReadRequestsAsync(Cancel).Take(ids.Length).CountAsync(Cancel);
        Assert.Equal(code is null, count == ids.Length);
        Assert.Equal(code, code is null ? null : (ulong)Assert.IsType<SessionException>(await session.Closed).Error);
    }

    // Section "GOAWAY". In draft 18 it says which requests it's too late for, and later ones "MUST be rejected". GOING_AWAY is 0x6.
    [Theory]
    [InlineData(22, "00", "10000d" + "0a" + "6d6f71743a2f2f622f78" + "9388")]
    [InlineData(18, "00", "10000e" + "0a" + "6d6f71743a2f2f622f78" + "9388" + "02")]
    [InlineData(18, "04", "10000e" + "0a" + "6d6f71743a2f2f622f78" + "9388" + "06")]
    [InlineData(18, null, "10000e" + "0a" + "6d6f71743a2f2f622f78" + "9388" + "00")]
    public async Task A_server_can_send_its_client_to_a_new_session(int draft, string? requestId, string goaway)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        MoqtSession session = await StartAsync();
        ITransportStream control = await _client.AcceptStreamAsync(Cancel);
        await ReadAsync(control, count: 100); // The setup message.
        if (requestId is not null)
        {
            await OpenAsync("030007" + requestId + Track + "00");
            await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        }

        _ = session.GoAwayAsync(TimeSpan.FromSeconds(5), new("moqt://b/x"));

        Assert.Equal(goaway, await ReadAsync(control, count: 100));
    }

    [Fact]
    public async Task Requests_that_come_after_a_goaway_are_turned_down()
    {
        MoqtSession session = await StartAsync();
        _ = session.GoAwayAsync();

        ITransportStream request = await OpenAsync("030007" + "00" + Track + "00");

        Assert.StartsWith("05", await ReadAsync(request, count: 3));
        Assert.Equal("06", await ReadAsync(request, count: 1));
        Assert.False(session.Closed.IsCompleted);
    }

    // Draft 23, section "GOAWAY" (change #1966): only the receiver of a request may send a GOAWAY on its request stream,
    // so the receiver getting one closes the session with PROTOCOL_VIOLATION (0x3). Drafts 18 and 22 don't restrict the direction.
    [Theory]
    [InlineData(18, "af000000", "030007", "1000020000", false)]
    [InlineData(22, "af000000", "030007", "1000020000", false)]
    [InlineData(23, "af0000", "0307", "10020000", true)] // Draft 23 frames a control or request message's length as a variable-length integer.
    public async Task Draft_23_refuses_a_goaway_to_the_receiver_of_a_request(int draft, string setup, string subscribeHeader, string goaway, bool closes)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        await OpenAsync(setup, bidirectional: false);
        MoqtSession session = await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel, new() { Time = _time });
        ITransportStream stream = await OpenAsync(subscribeHeader + "00" + Track + "00");
        await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(), properties: []);

        await SendAsync(stream, goaway);

        if (closes)
        {
            Assert.Equal(0x3ul, (ulong)Assert.IsType<SessionException>(await session.Closed).Error);
        }
        else
        {
            await OpenAsync("030007" + "02" + "0101610163" + "00"); // A second subscribe, to a different track (a--c).
            _ = await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel); // Still reading requests, so the GOAWAY didn't close it.
            Assert.False(session.Closed.IsCompleted);
        }
    }

    // Draft 23, section "Fill Semantics": a fill fetch stream from an offer we don't serve is stopped, not a reason to close the session.
    [Fact]
    public async Task Draft_23_stops_reading_a_fill_fetch_stream()
    {
        (_client, _server) = InMemoryConnection.CreatePair(23);
        await OpenAsync("af0000", bidirectional: false); // The client's control stream; draft 23 frames the setup length as a variable-length integer.
        MoqtSession session = await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel, new() { Time = _time });

        ITransportStream fill = await OpenAsync("05" + "00", bidirectional: false); // A fill fetch stream, for request 0.
        await fill.WritingEnded.WaitAsync(TimeSpan.FromSeconds(5), Cancel); // This side stops reading it, so the client gets STOP_SENDING.

        await OpenAsync("0307" + "00" + Track + "00"); // A normal subscribe still arrives, so the session stayed open.
        _ = await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Session initialization": "Bidirectional streams MUST NOT begin with any other message type".
    [Theory]
    [InlineData("040002" + "0700", true, 0x303)]
    [InlineData("030007" + "00" + Track + "00", false, 0x200)]
    public async Task A_stream_of_the_wrong_kind_closes_the_session(string bytes, bool bidirectional, ulong code)
    {
        MoqtSession session = await StartAsync();

        await OpenAsync(bytes, bidirectional);

        Assert.Equal(code, Assert.IsType<SessionException>(await session.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    [Theory]
    [InlineData("070001" + "00", 0x303)] // There is nothing to answer.
    [InlineData("220001" + "00", 0x304)] // Section "PUBLISH_STATE_NOTIFY": "sent only by the publisher".
    [InlineData("220001" + "00", 0x304, true)]
    public async Task A_message_that_a_subscriber_cant_send_closes_the_session(string bytes, ulong code, bool isOffer = false)
    {
        MoqtSession session = await StartAsync();
        ITransportStream request;
        if (isOffer)
        {
            await _client.AcceptStreamAsync(Cancel); // The control stream.
            _ = session.PublishAsync(s_track, new(), properties: [], Cancel);
            request = await _client.AcceptStreamAsync(Cancel);
        }
        else
        {
            request = await OpenAsync("030007" + "00" + Track + "00");
            await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(), properties: []);
        }

        await SendAsync(request, bytes);

        Assert.Equal(code, Assert.IsType<SessionException>(await session.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    [Fact]
    public async Task Objects_reach_the_subscriber()
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync(new());

        SubgroupSender sender = publication.OpenSubgroup(groupId: 3, hasProperties: true);
        await sender.WriteAsync(0, new byte[] { 0xaa }, properties: new byte[] { 0x20, 0x05 });
        await sender.WriteAsync(4, default, ObjectStatus.EndOfGroup);
        await sender.EndAsync();
        await publication.EndAsync(PublishDoneStatus.TrackEnded, "end");

        SubgroupReader reader = Assert.Single(await subscription.ReadSubgroupsAsync(Cancel).ToArrayAsync(Cancel));
        Assert.Equal((3ul, 0ul, (byte?)128, true), (reader.Header.GroupId, reader.Header.SubgroupId!.Value, reader.Header.Priority, reader.Header.StartsSubgroup));
        Assert.True(await reader.ReadAsync());
        Assert.Equal([0x20, 0x05], reader.Properties.ToArray());
        Assert.False(await reader.ReadAsync());
        Assert.Equal((4ul, ObjectStatus.EndOfGroup), (reader.ObjectId, reader.Status));
        Assert.Equal(1ul, (await subscription.Done)!.StreamCount);
    }

    // Section "Location Filters": "A publisher MUST NOT send objects from outside the requested range."
    // Section "Closing Subgroup Streams": leaving out later objects resets the stream, and leaving out earlier ones doesn't.
    [Theory]
    [InlineData(5, 1, 9, 9, new ulong[] { 1, 2 }, false)]
    [InlineData(5, 1, 5, 1, new ulong[] { 1 }, true)]
    [InlineData(6, 0, 9, 9, new ulong[0], false)]
    [InlineData(0, 0, 4, 9, new ulong[0], false)]
    public async Task Only_objects_in_the_range_are_sent(
        ulong startGroup, ulong startObject, ulong endGroup, ulong endObject, ulong[] expected, bool isReset)
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync(
            new() { Filter = new(LocationFilterType.Range, new(startGroup, startObject), new(endGroup, endObject)) });

        SubgroupSender sender = publication.OpenSubgroup(groupId: 5);
        for (ulong id = 0; id < 3; id++)
        {
            await sender.WriteAsync(id, default);
        }

        if (expected.Length > 0)
        {
            SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
            Assert.False(reader.Header.StartsSubgroup);
            foreach (ulong id in expected)
            {
                Assert.True(await reader.ReadAsync());
                Assert.Equal(id, reader.ObjectId);
            }

            await sender.EndAsync();
            Assert.Equal(isReset, await Record.ExceptionAsync(async () => Assert.False(await reader.ReadAsync())) is QuicException);
        }

        await publication.EndAsync(PublishDoneStatus.TrackEnded, "end");
        Assert.Equal(expected.Length > 0 ? 1ul : 0, (await subscription.Done.WaitAsync(Cancel))!.StreamCount);
    }

    // Section "Subscription State Management": the publisher "MUST reset any open streams".
    [Fact]
    public async Task A_subscriber_that_cancels_gets_nothing_more()
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync(new());
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);
        await sender.WriteAsync(0, new byte[] { 1 });
        SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        await reader.ReadAsync();
        await reader.ReadPayloadAsync(new byte[1]);

        subscription.Cancel();

        await Assert.ThrowsAsync<QuicException>(async () => await reader.ReadAsync());
        await Assert.ThrowsAsync<TaskCanceledException>(() => Task.Delay(TimeSpan.FromSeconds(4), publication.Over));
        await sender.WriteAsync(1, new byte[] { 1 });
        await sender.EndAsync();
        await publication.OpenSubgroup(groupId: 1).WriteAsync(0, new byte[] { 1 });
    }

    // Section "FORWARD Parameter": in draft 18 the answer says how the subscription starts out, and in draft 22 the offer does. The default is 1.
    [Theory]
    [InlineData(22, "00", "00", "50")]
    [InlineData(22, "01" + "1000", "00", null)]
    [InlineData(18, "01" + "1000", "00", "50")]
    [InlineData(18, "00", "01" + "1000", null)]
    public async Task A_track_can_be_offered(int draft, string parameters, string answer, string? stream)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        MoqtSession session = await StartAsync();
        await _client.AcceptStreamAsync(Cancel); // The control stream.
        Task<Publication> publishing = session.PublishAsync(s_track, new() { Forward = parameters == "00" ? null : false }, [0x0e, 0x05], Cancel);
        ITransportStream request = await _client.AcceptStreamAsync(Cancel);
        string body = "01" + Track + "01" + parameters + "0e05";
        Assert.Equal($"1d00{body.Length / 2:x2}{body}", await ReadAsync(request, count: 100));

        await SendAsync(request, $"0700{answer.Length / 2:x2}{answer}");
        Publication publication = await publishing;
        await publication.OpenSubgroup(groupId: 0).WriteAsync(0, new byte[] { 1 });
        Task<ITransportStream> accepting = _client.AcceptStreamAsync(Cancel);

        Assert.Equal(stream is not null, accepting.IsCompleted);
        Assert.Equal(stream, stream is null ? null : await ReadAsync(await accepting, count: 1));
    }

    [Fact]
    public async Task An_offer_can_be_turned_down()
    {
        MoqtSession session = await StartAsync();
        await _client.AcceptStreamAsync(Cancel); // The control stream.
        Task<Publication> publishing = session.PublishAsync(s_track, new(), properties: [], Cancel);

        await SendAsync(await _client.AcceptStreamAsync(Cancel), "050005" + "2000" + "026e6f");

        Assert.Equal(0x20ul, (ulong)(await Assert.ThrowsAsync<RequestException>(() => publishing)).Error);
    }

    // Section "Delivery Timeouts and Data Reliability": OBJECT_DELIVERY_TIMEOUT is property and parameter 0x2, in milliseconds.
    // The smaller one counts, 0 is none, and one of 2^64 - 1 may as well be none. DELIVERY_TIMEOUT is 0x2.
    [Theory]
    [InlineData("", "", false)] // A track that isn't marked is complete.
    [InlineData("0200", "010200", false)]
    [InlineData("02ffffffffffffffffff", "", false)]
    [InlineData("0280c8", "", true)]
    [InlineData("0014" + "0280c8", "", true)] // After another property.
    [InlineData("", "010280c8", true)]
    [InlineData("02bfff", "010280c8", true)]
    [InlineData("0280c8", "0102bfff", true)]
    [InlineData("0280c8", "010200", true)]
    public async Task An_object_that_waits_too_long_is_given_up(string property, string parameter, bool isLive)
    {
        parameter = parameter == "" ? "00" : parameter;
        (Publication publication, ITransportStream request) = await AcceptByHandAsync($"0300{6 + (parameter.Length / 2):x2}00{Track}{parameter}", property);
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);

        Task writing = sender.WriteAsync(0, new byte[100_000]).AsTask(); // More than there is room for.
        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);
        Assert.False(writing.IsCompleted);
        _time.Advance(TimeSpan.FromSeconds(1));

        if (isLive)
        {
            await writing.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
            Assert.Equal(0x2ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(stream, count: 1))).ErrorCode);
            await sender.WriteAsync(1, new byte[] { 1 }); // The section also says not to go on with the subgroup on a new stream.
            await sender.EndAsync();
            await publication.OpenSubgroup(groupId: 1).WriteAsync(0, new byte[] { 1 });
            Assert.StartsWith("50" + "01" + "01", await ReadAsync(await _client.AcceptStreamAsync(Cancel), count: 100));
            Assert.False(publication.Over.IsCancellationRequested);
        }
        else
        {
            await ReadExactlyAsync(stream, 100_000);
            await writing.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        }
    }

    // The section also has SUBGROUP_DELIVERY_TIMEOUT, which is 0x6: the time from the end of a subgroup until all of it has arrived.
    [Theory]
    [InlineData("0680c8", "00", true)]
    [InlineData("", "010680c8", true)]
    [InlineData("0280c8", "00", false)] // The timeout for objects is only about the time before that.
    [InlineData("0680c8", "00", false)]
    public async Task A_subgroup_that_arrives_too_late_is_cut_off(string property, string parameter, bool isLate)
    {
        (Publication publication, _) = await AcceptByHandAsync($"0300{6 + (parameter.Length / 2):x2}00{Track}{parameter}", property);
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);
        await sender.WriteAsync(0, new byte[] { 1 });
        await sender.EndAsync();
        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);

        if (isLate)
        {
            _time.Advance(TimeSpan.FromSeconds(1));
            await sender.Arrived.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
            Assert.Equal(0x2ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(stream, count: 1))).ErrorCode);
        }
        else
        {
            Assert.EndsWith("01", await ReadAsync(stream, count: 100));
            Assert.Equal("", await ReadAsync(stream, count: 1));
            await sender.Arrived.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
            _time.Advance(TimeSpan.FromSeconds(1));
            Assert.Equal("", await ReadAsync(stream, count: 1));
        }
    }

    // In draft 22, the first object of a subgroup can have the timeouts as properties, "overriding the Track-level value for that subgroup".
    // The subscriber doesn't have to want that object. Here the track has 200 ms for its objects, and 100,000 bytes are more than there is room for.
    [Theory]
    [InlineData(22, "00", "02bfff", "", false)]
    [InlineData(22, "00", "0200", "", false)] // An explicit 0 overrides it too, so there is no timeout.
    [InlineData(22, "010280c8", "0200", "", true)] // The subscriber's still counts then.
    [InlineData(22, "00", "0600", "", true)] // The other timeout.
    [InlineData(22, "00", "", "02bfff", true)] // Too late to count.
    [InlineData(22, "0121020001", "02bfff", "", false)] // A filter that starts at object 1.
    [InlineData(18, "00", "02bfff", "", true)]
    public async Task The_first_object_can_have_a_timeout_for_its_subgroup(int draft, string parameter, string first, string second, bool isLive)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        (Publication publication, _) = await AcceptByHandAsync($"0300{6 + (parameter.Length / 2):x2}00{Track}{parameter}", "0280c8");
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0, hasProperties: true);
        await sender.WriteAsync(0, new byte[] { 1 }, properties: Convert.FromHexString(first));

        Task writing = sender.WriteAsync(1, new byte[100_000], properties: Convert.FromHexString(second)).AsTask();
        Assert.False(writing.IsCompleted);
        _time.Advance(TimeSpan.FromSeconds(1));

        if (!isLive)
        {
            await ReadExactlyAsync(await _client.AcceptStreamAsync(Cancel), 100_000);
        }

        await writing.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    // Section "PUBLISH_DONE": streams are closed before it goes out, and the sender can still "enforce the subgroup delivery timeout" after it.
    [Theory]
    [InlineData("0600", "00")]
    [InlineData("0680c8", "02")]
    public async Task The_end_of_a_subscription_leaves_an_ended_subgroup_its_time(string timeout, string code)
    {
        (Publication publication, ITransportStream request) = await AcceptByHandAsync("030007" + "00" + Track + "00", "0600");
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0, hasProperties: true);
        await sender.WriteAsync(0, new byte[] { 1 }, properties: Convert.FromHexString(timeout));
        await sender.EndAsync();
        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);

        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");

        Assert.Equal("0b0003" + "020100", await ReadAsync(request, count: 100));
        _time.Advance(TimeSpan.FromSeconds(1));
        if (code == "02")
        {
            await sender.Arrived.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
            Assert.Equal(0x2ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(stream, count: 1))).ErrorCode);
        }
        else
        {
            Assert.EndsWith("01", await ReadAsync(stream, count: 100));
            Assert.Equal("", await ReadAsync(stream, count: 1));
        }
    }

    // Section "Delivery Timeouts and Data Reliability": the time starts when the publisher has the object, wherever it waits then. DELIVERY_TIMEOUT is 0x2.
    [Theory]
    [InlineData(500, false)]
    [InlineData(1000, true)]
    public async Task An_object_can_have_waited_before_it_is_sent(int waited, bool isTooLate)
    {
        (Publication publication, _) = await AcceptByHandAsync("030007" + "00" + Track + "00", "0283e8");
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);
        await sender.WriteAsync(0, new byte[] { 1 });
        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);
        await ReadAsync(stream, count: 100);

        await sender.WriteAsync(1, new byte[] { 2 }, waited: TimeSpan.FromMilliseconds(waited));

        if (isTooLate)
        {
            Assert.Equal(0x2ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(stream, count: 1))).ErrorCode);
        }
        else
        {
            Assert.Equal("000102", await ReadAsync(stream, count: 100));
        }
    }

    // The same section: the subgroup's time starts when the publisher is "notified of this fact by the application", and not when the end is sent.
    [Theory]
    [InlineData(0, 1_000_000)]
    [InlineData(500, 1)]
    public async Task A_subgroup_can_end_while_some_of_it_still_waits(int waited, int length)
    {
        (Publication publication, _) = await AcceptByHandAsync("03000a" + "00" + Track + "01" + "0681f4");
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);
        Task writing = sender.WriteAsync(0, new byte[length]).AsTask();
        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);

        sender.StartEnding(TimeSpan.FromMilliseconds(waited));
        _time.Advance(TimeSpan.FromMilliseconds(500 - waited));

        await writing.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        await sender.EndAsync();
        await sender.Arrived.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        Assert.Equal(0x2ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(stream, count: 1))).ErrorCode);
    }

    // Section "Subgroup Header": without the bit 0x40, the first object isn't the subgroup's first. With 0x08, the end of the stream is the end of the group.
    [Fact]
    public async Task A_subgroup_can_start_later_and_says_when_all_of_it_has_arrived()
    {
        (Publication publication, _) = await AcceptByHandAsync("030007" + "00" + Track + "00");
        SubgroupSender sender = publication.OpenSubgroup(groupId: 5, priority: 3, startsSubgroup: false, endsGroup: true);
        await sender.WriteAsync(2, new byte[] { 1 });
        await sender.EndAsync();
        Assert.False(sender.Arrived.IsCompleted);

        Assert.Equal("18" + "01" + "05" + "03" + "020101", await ReadAsync(await _client.AcceptStreamAsync(Cancel), count: 100));

        await sender.Arrived.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
    }

    // An application that writes an object now and then doesn't lose the stream in between.
    [Fact]
    public async Task Only_waiting_counts_and_not_the_time_between_objects()
    {
        (Publication publication, ITransportStream request) = await AcceptByHandAsync("030007" + "00" + Track + "00");
        await SendAsync(request, "020005" + "02" + "01" + "0280c8"); // A subscriber can change it too.
        await ReadAsync(request, count: 100);
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);

        await sender.WriteAsync(0, new byte[] { 1 });
        _time.Advance(TimeSpan.FromSeconds(1));
        await sender.WriteAsync(1, new byte[] { 2 });
        await sender.EndAsync();

        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);
        Assert.EndsWith("02", await ReadAsync(stream, count: 100));
        Assert.Equal("", await ReadAsync(stream, count: 1));
    }

#if DEBUG
    [Fact(Skip = "The compiler makes async methods allocate in debug builds.")]
#else
    [Fact]
#endif
    public async Task Sending_objects_of_a_live_track_allocates_nothing()
    {
        var connection = new FakeConnection(_ => Task.FromResult<ITransportStream>(new TestStream([], atATime: 0)));
        var publication = new Publication(connection, new(new TestStream([], atATime: 0), MoqtDraft.Draft22), trackAlias: 1, new(), largest: null, properties: [0x02, 0x7f]);
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);
        byte[] payload = new byte[100];
        await sender.WriteAsync(0, payload);
        long before = GC.GetAllocatedBytesForCurrentThread();

        for (ulong id = 1; id < 1000; id++)
        {
            await sender.WriteAsync(id, payload);
        }

        Allocations.AssertNoneSince(before);
    }

#if DEBUG
    [Fact(Skip = "The compiler makes async methods allocate in debug builds.")]
#else
    [Fact]
#endif
    public async Task Sending_objects_allocates_nothing_while_the_network_is_busy()
    {
        var stream = new WaitingStream();
        var publication = new Publication(
            new FakeConnection(_ => Task.FromResult<ITransportStream>(stream)), new(new TestStream([], atATime: 0), MoqtDraft.Draft22), trackAlias: 1, new(), largest: null, properties: []);
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);
        byte[] payload = new byte[100_000]; // Long enough for two writes.
        long before = 0;

        for (ulong id = 0; id < 2000; id++)
        {
            before = id == 1000 ? GC.GetAllocatedBytesForCurrentThread() : before;
            ValueTask writing = sender.WriteAsync(id, payload);
            stream.FinishWrite();
            stream.FinishWrite();
            Assert.True(writing.IsCompleted);
            await writing;
        }

        Allocations.AssertNoneSince(before);
    }

    [Fact]
    public void Sending_objects_in_datagrams_allocates_nothing()
    {
        var publication = new Publication(
            new FakeConnection(_ => throw new NotSupportedException()), new(new TestStream([], atATime: 0), MoqtDraft.Draft22), trackAlias: 1, new(), largest: null, properties: [0x02, 0x7f]);
        byte[] payload = new byte[1000];
        Assert.True(publication.TrySend(new(0, GroupId: 1, ObjectId: 1000, Priority: null, payload))); // The longest one makes room for the others.
        long before = GC.GetAllocatedBytesForCurrentThread();

        for (ulong id = 1; id < 1000; id++)
        {
            publication.TrySend(new(0, GroupId: 0, id, Priority: null, payload));
        }

        Allocations.AssertNoneSince(before);
    }

    // Section "REQUEST_UPDATE". REQUEST_OK is 0x7, with the largest object as parameter 0x9.
    [Fact]
    public async Task A_subscriber_can_pause_and_resume()
    {
        (Publication publication, ITransportStream request) = await AcceptByHandAsync("030009" + "00" + Track + "01" + "1000");
        SubgroupSender sender = publication.OpenSubgroup(groupId: 3);
        await sender.WriteAsync(0, new byte[] { 0xaa });

        await SendAsync(request, "020004" + "02" + "01" + "1001");
        Assert.Equal("070004" + "01" + "09" + "0300", await ReadAsync(request, count: 7));
        await sender.WriteAsync(1, new byte[] { 0xbb });
        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);
        Assert.Equal("10" + "01" + "03" + "80" + "01" + "01" + "bb", await ReadAsync(stream, count: 6) + await ReadAsync(stream, count: 1));

        await SendAsync(request, "020004" + "04" + "01" + "1000");
        Assert.Equal("070004" + "01" + "09" + "0301", await ReadAsync(request, count: 7));
        await sender.WriteAsync(2, new byte[] { 0xcc });
        await sender.EndAsync();
        await Assert.ThrowsAsync<QuicException>(() => ReadAsync(stream, count: 1));
    }

    [Fact]
    public async Task Both_sides_of_this_library_agree_on_a_change()
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync(new());

        await subscription.UpdateAsync(new() { Forward = false });
        Assert.False(publication.Includes(new(5, 1)));
        Assert.Equal(new Location(5, 1), (await subscription.UpdateAsync(new() { Forward = true })).LargestObject);
        Assert.True(publication.Includes(new(5, 2)));
    }

    // Draft 22, section "Fill Semantics": a fill that can't be served still "MUST open a fill fetch stream and reset it".
    // There is none if there are no older objects or the subscription is paused, not even once it's resumed.
    [Theory]
    [InlineData("030009" + "00" + Track + "01" + "2300", true, "01")]
    [InlineData("030009" + "00" + Track + "01" + "2300", false, "00")]
    [InlineData("03000b" + "00" + Track + "02" + "1000" + "1300", true, "00")]
    public async Task A_fill_is_refused(string subscribe, bool hasObjects, string streams)
    {
        MoqtSession session = await StartAsync();
        await _client.AcceptStreamAsync(Cancel); // The control stream.
        ITransportStream request = await OpenAsync(subscribe);
        SubscribeRequest asked = await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        Publication publication = await asked.AcceptAsync(new() { LargestObject = hasObjects ? new(4, 2) : null }, properties: []);
        await ReadAsync(request, count: 100);

        if (streams == "01")
        {
            ITransportStream fill = await _client.AcceptStreamAsync(Cancel);
            Assert.Equal(0x0ul, (await Assert.ThrowsAsync<QuicException>(() => ReadToEndAsync(fill))).ErrorCode);
            Assert.Equal([0x05, 0x00], _server.LastOpened!.LastWrite); // Section "Fetch Header", with the ID of the request that asked for it.
        }

        await SendAsync(request, "020004" + "02" + "01" + "1001");
        await ReadAsync(request, count: 100);

        // Section "PUBLISH_DONE": the number of streams is "including any fill fetch streams".
        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        Assert.Equal("0b0003" + "02" + streams + "00", await ReadAsync(request, count: 100));
    }

    // Section "Fill Semantics". The track has objects 0 to 2 of group 5. On a fetch stream, 0x10c is the end of an unknown range, here up to the end of group 4.
    [Theory]
    [InlineData("01" + "23" + "03" + "210101", 22, "1c0500800101" + "10800101" + "10800101")] // From the start of the current group.
    [InlineData("01" + "23" + "01" + "210101", 23, "1c0500800101" + "10800101" + "10800101")]
    [InlineData("01" + "23" + "04" + "21020501", 22, "1c0501800101" + "10800101")] // From object 1.
    [InlineData("01" + "23" + "05" + "2103050100", 22, "1c0501800101" + "10800101")] // From there to the end of the group, or as far as that goes.
    [InlineData("01" + "23" + "06" + "210404010101", 22, "810c04ffffffffffffffffff" + "1c0000800101" + "10800101")] // From object 1 of group 4 to object 1 of group 5.
    [InlineData("01" + "23" + "05" + "210101" + "0102", 22, "1c0500800101" + "10800101" + "10800101")] // With the newest group first, which makes no difference here.
    [InlineData("02" + "210101" + "0200", 22, "1c0500800101" + "10800101" + "10800101")] // Without a filter, that of the subscription counts.
    [InlineData("01" + "23" + "03" + "210100", 22, null)] // From the next group, so there is nothing.
    [InlineData("02" + "2105" + "0200", 22, null)] // From the next object.
    public async Task A_fill_brings_older_objects(string parameters, int draft, string? objects)
    {
        PublishedTrack track = CreateTrack(objects: 3, out _);
        int length = 6 + (parameters.Length / 2);
        ITransportStream request = await SubscribeByHandAsync(track, "03" + (draft == 22 ? $"{length:x4}" : $"{length:x2}") + "00" + Track + parameters, draft);

        if (objects is not null)
        {
            Assert.Equal("0500" + objects, await ReadToEndAsync(await _client.AcceptStreamAsync(Cancel)));
        }

        Task ending = track.DisposeAsync().AsTask();
        Assert.EndsWith("02" + (objects is null ? "00" : "01") + "00", await ReadToEndAsync(request), StringComparison.Ordinal); // The number of streams.
        await ending;
    }

    // "The fill range never extends beyond Largest Object", which is the one in the answer.
    [Fact]
    public async Task An_update_can_ask_for_older_objects()
    {
        PublishedTrack track = CreateTrack(objects: 1, out SubgroupWriter subgroup);
        ITransportStream request = await SubscribeByHandAsync(track, draft: 22);
        track.Send(subgroup, objectId: 1, [2], []);
        await ReadExactlyAsync(await _client.AcceptStreamAsync(Cancel), count: 7);

        await SendAsync(request, "020009" + "02" + "01" + "23" + "05" + "2005" + "010101"); // With priority 5, from the start of the group.

        Assert.Equal("070004" + "01" + "09" + "0501", await ReadAsync(request, count: 7));
        Assert.Equal("0502" + "1c0500800101" + "10800102", await ReadToEndAsync(await _client.AcceptStreamAsync(Cancel)));
        Assert.Equal(ushort.MaxValue - ((5 << 8) | 128), _server.LastPriority);

        await SendAsync(request, "020006" + "04" + "01" + "2102" + "0501"); // From here on, this filter also counts for a fill without one.
        await ReadAsync(request, count: 7);
        await SendAsync(request, "020004" + "06" + "01" + "2300");
        Assert.Equal("0506" + "1c0501800102", await ReadToEndAsync(await _client.AcceptStreamAsync(Cancel)));
    }

    // Section "Opening and Closing Fill Fetch Streams": if the subscriber cancels, "the publisher MUST reset any open fill fetch streams".
    // If the track ends, nothing says so, and the subscriber may still wait for the rest.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_ends_when_the_subscriber_leaves(bool leaves)
    {
        PublishedTrack track = CreateTrack(objects: 2, out _, size: 1 << 20, length: 100_000);
        ITransportStream request = await SubscribeByHandAsync(track, "03000c" + "00" + Track + "01" + "2303" + "210101", draft: 22);
        ITransportStream fill = await _client.AcceptStreamAsync(Cancel);

        if (leaves)
        {
            request.StopReading(errorCode: 1);
            await _server.LastOpened!.WritingEnded;
            Assert.Equal((ulong)StreamError.Cancelled, (await Assert.ThrowsAsync<QuicException>(() => ReadToEndAsync(fill))).ErrorCode);
            return;
        }

        Task ending = track.DisposeAsync().AsTask();
        await ReadToEndAsync(request);
        await ending;
        await request.WriteAsync(default, endStream: true);
        Task closing = _session!.DisposeAsync().AsTask(); // Which waits for the rest too.
        Assert.Equal(200_000, (await ReadToEndAsync(fill)).Split("01").Length - 1, tolerance: 20);
        await closing;
    }

    // Section "GROUP ORDER Parameter": with the newest group first, the older ones would have to come after it, which we don't do.
    [Theory]
    [InlineData("01" + "23" + "05" + "210102" + "0102", "")] // The fill's own order
    [InlineData("02" + "2202" + "01" + "03" + "210102", "")] // comes before the subscription's,
    [InlineData("01" + "23" + "03" + "210102", "2202")] // and that before the track's.
    public async Task A_fill_that_cant_be_sent_is_reset(string parameters, string properties)
    {
        var track = new PublishedTrack(s_track, Convert.FromHexString(properties), largest: null) { MaxNewestGroupSize = 1000 };
        track.Send(track.StartSubgroup(new(0, GroupId: 5, SubgroupId: 0, Priority: 128, HasProperties: false, EndsGroup: false, StartsSubgroup: true)), objectId: 0, [1], []);

        await SubscribeByHandAsync(track, $"03{6 + (parameters.Length / 2):x4}00" + Track + parameters, draft: 22);

        ITransportStream fill = await _client.AcceptStreamAsync(Cancel);
        await Assert.ThrowsAsync<QuicException>(() => ReadToEndAsync(fill));
    }

    [Theory]
    [InlineData("0102", false, false)] // It won't be sent in this order anyway,
    [InlineData("", true, false)] // nobody wants objects of this track any more,
    [InlineData("", false, true)] // or the subscriber hasn't allowed a stream for too long.
    public async Task A_track_ends_without_a_fill_that_gets_no_stream(string order, bool isMalformed, bool takesTooLong)
    {
        PublishedTrack track = CreateTrack(objects: 1, out _);
        string fill = "01" + "23" + (order == "" ? "03" : "05") + "210102" + order;
        ITransportStream request = await SubscribeByHandAsync(track, $"03{6 + (fill.Length / 2):x4}00" + Track + fill, draft: 22, room: new TaskCompletionSource().Task);

        Task ending = track.EndAsync(isMalformed ? PublishDoneStatus.MalformedTrack : PublishDoneStatus.TrackEnded, "");
        _time.Advance(takesTooLong ? track.SubscriberTimeout : TimeSpan.Zero);

        await ReadToEndAsync(request);
        await request.WriteAsync(default, endStream: true);
        await ending;
    }

    // Section "FETCH": a publisher "indicates the range of Unknown Objects". A reset could overtake the header, and then the subscriber doesn't know what it was about.
    [Theory]
    [InlineData(22)]
    [InlineData(23)]
    public async Task A_track_that_keeps_nothing_says_so(int draft)
    {
        PublishedTrack track = CreateTrack(objects: 3, out _, size: 0);

        await SubscribeByHandAsync(track, (draft == 23 ? "030c" : "03000d") + "00" + Track + "01" + "23" + (draft == 23 ? "01" : "04" + "01") + "210101", draft);

        ITransportStream fill = await _client.AcceptStreamAsync(Cancel);
        Assert.Equal("0500" + "810c0502", await ReadToEndAsync(fill)); // Up to object 2 of group 5, all are unknown.
    }

    // Section "Subgroup Header": the bit 0x08 says that a subgroup has the last object of its group, and then its end says that there are no others.
    // Someone who joins after that object gets an empty one. This one is subgroup 2 (0x04), and its first object isn't there (0x40).
    [Theory]
    [InlineData(true, true, 0)]
    [InlineData(false, true, 0)]
    [InlineData(true, false, 3)] // An object says it instead of the header.
    [InlineData(false, false, 4)]
    public async Task A_subscriber_hears_that_a_group_has_ended(bool isFirst, bool endsGroup, int status)
    {
        PublishedTrack track = CreateTrack(objects: 0, out _);
        SubgroupWriter subgroup = Start(track, endsGroup);
        track.Send(subgroup, objectId: 7, [], [], (ObjectStatus)status);
        if (!isFirst)
        {
            track.End(subgroup);
        }

        ITransportStream request = await SubscribeByHandAsync(track, "03000b" + "00" + Track + "02" + "2105" + "0102", draft: 22); // What comes next, with the newest group first.
        track.End(subgroup);

        Assert.Equal("1c" + "01" + "05" + "02" + "09", await ReadToEndAsync(await _client.AcceptStreamAsync(Cancel)));
        track.Send(Start(track, endsGroup, group: 6), objectId: 0, [1], []); // Which doesn't have to wait for anything.
        ITransportStream next = await _client.AcceptStreamAsync(Cancel);
        Task ending = track.DisposeAsync().AsTask();
        Assert.Equal((endsGroup ? "5c" : "54") + "01" + "06" + "02" + "09" + "000101", await ReadToEndAsync(next));
        Assert.Equal("0b0003" + "02" + "02" + "00", await ReadToEndAsync(request));
        await ending;
    }

    [Theory]
    [InlineData("00", false, true, 1000)] // The header doesn't say that it has the last object.
    [InlineData("00", true, false, 1000)] // There were others.
    [InlineData("00", false, false, 1000, 3)]
    [InlineData("00", true, true, 0)] // Nothing is kept, so the subscriber can't get the rest of the group.
    [InlineData("01" + "210100", true, true, 1000)] // It wants the next group,
    [InlineData("01" + "1000", true, true, 1000)] // or nothing now.
    public async Task A_subscriber_only_hears_of_an_end_that_matters(string parameters, bool endsGroup, bool isComplete, int size, int status = 0)
    {
        PublishedTrack track = CreateTrack(objects: 0, out _, size);
        SubgroupWriter subgroup = Start(track, endsGroup);
        track.Send(subgroup, objectId: 0, [], [], (ObjectStatus)status);

        ITransportStream request = await SubscribeByHandAsync(track, $"03{6 + (parameters.Length / 2):x4}00" + Track + parameters, draft: 22);
        track.End(subgroup, isComplete);

        Task ending = track.DisposeAsync().AsTask();
        Assert.Equal("0b0003" + "02" + "00" + "00", await ReadToEndAsync(request));
        await ending;
    }

    [Theory]
    [InlineData(5, 1000)] // Too large to keep.
    [InlineData(6, 1)] // There is a newer group.
    public async Task An_earlier_end_can_matter_just_as_little(ulong group, int length)
    {
        PublishedTrack track = CreateTrack(objects: 0, out _);
        SubgroupWriter subgroup = Start(track, endsGroup: true);
        track.Send(subgroup, objectId: 0, [1], []);
        if (group == 5)
        {
            track.Send(subgroup, objectId: 1, new byte[length], []);
        }

        track.End(subgroup);
        if (group == 6)
        {
            track.Send(Start(track, endsGroup: true, group), objectId: 0, new byte[length], []);
        }

        ITransportStream request = await SubscribeByHandAsync(track);

        Task ending = track.DisposeAsync().AsTask();
        Assert.Equal("0b0003" + "02" + "00" + "00", await ReadToEndAsync(request));
        await ending;
    }

    // The other side may not allow another stream yet.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_end_waits_for_its_stream_until_the_subscriber_is_given_up(bool isGivenUp)
    {
        var opening = new TaskCompletionSource<ITransportStream>();
        var publication = new Publication(
            new FakeConnection(opening.Task.WaitAsync), new(new TestStream([], atATime: 0), MoqtDraft.Draft22), trackAlias: 1, new(), largest: null, properties: []);
        var queue = new GroupQueue(_time);
        queue.End();

        Task sending = queue.SendAsync(_ => publication.OpenSubgroup(groupId: 0, endsGroup: true), _ => { });

        Assert.False(sending.IsCompleted);
        if (isGivenUp)
        {
            queue.GiveUp();
        }
        else
        {
            opening.SetResult(await _server.OpenStreamAsync(bidirectional: false, priority: 0, Cancel));
            Assert.Equal("58" + "01" + "00" + "80", await ReadToEndAsync(await _client.AcceptStreamAsync(Cancel)));
        }

        await sending.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    // Draft 18, section "Joining Fetches": one that comes before the subscription has started waits for that. Here, it even overtakes the SUBSCRIBE.
    // REQUEST_ERROR is 0x5, INVALID_RANGE 0x11 and INVALID_JOINING_REQUEST_ID 0x32.
    [Theory]
    [InlineData(true, "11")] // The track has no objects.
    [InlineData(false, "32")]
    public async Task A_fetch_waits_for_its_subscription(bool isAccepted, string error)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft: 18);
        MoqtSession session = await StartAsync();
        ITransportStream fetch = await OpenAsync("160005" + "02" + "02" + "00" + "00" + "00");
        Task<string> answer = ReadAsync(fetch, count: 5);

        await OpenAsync("030007" + "00" + Track + "00");
        SubscribeRequest request = await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        _time.Advance(TimeSpan.FromMinutes(1)); // The application can take its time.
        Assert.False(answer.IsCompleted);
        await (isAccepted ? request.AcceptAsync(new(s_track)) : request.RejectAsync(RequestError.DoesNotExist));

        Assert.StartsWith("0500", await answer, StringComparison.Ordinal);
        Assert.EndsWith(error + "00", await answer, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_fetch_can_join_a_track_that_was_offered()
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft: 18);
        MoqtSession session = await StartAsync();
        await _client.AcceptStreamAsync(Cancel); // The control stream.
        Task publishing = session.PublishAsync(CreateTrack(objects: 1, out _), Cancel);
        ITransportStream offer = await _client.AcceptStreamAsync(Cancel);
        await SendAsync(offer, "07000100");
        await publishing;

        await OpenAsync("160005" + "00" + "02" + "01" + "00" + "00");

        Assert.Equal("0500" + "1c0500800101", await ReadToEndAsync(await _client.AcceptStreamAsync(Cancel)));
    }

    // FETCH_OK is 0x18, and names the last object plus 1. Section "PUBLISH_DONE": its number of streams is that of the subscription.
    [Fact]
    public async Task A_fetch_brings_what_the_subscription_has_missed()
    {
        PublishedTrack track = CreateTrack(objects: 1, out SubgroupWriter subgroup);
        ITransportStream request = await SubscribeByHandAsync(track);
        track.Send(subgroup, objectId: 1, [2], []);
        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);
        await ReadExactlyAsync(stream, count: 7);
        await SendAsync(request, "020004" + "02" + "01" + "1000" + "020004" + "04" + "01" + "1001"); // Paused and resumed, so it starts again after object 1.
        await ReadExactlyAsync(request, count: 14);
        track.Send(subgroup, objectId: 2, [3], []);
        await ReadExactlyAsync(stream, count: 3);
        await SendAsync(request, "020004" + "06" + "01" + "1001"); // That changes nothing.
        await ReadExactlyAsync(request, count: 7);

        ITransportStream fetch = await OpenAsync("160007" + "08" + "02" + "00" + "00" + "01" + "2005"); // With priority 5.

        Assert.Equal("0508" + "1c0500800101" + "10800102", await ReadToEndAsync(await _client.AcceptStreamAsync(Cancel)));
        Assert.Equal("180004" + "00" + "0502" + "00", await ReadToEndAsync(fetch));
        Assert.Equal(ushort.MaxValue - ((5 << 8) | 128), _server.LastPriority);
        Task ending = track.DisposeAsync().AsTask();
        await ReadToEndAsync(stream);
        Assert.Equal("0b0003" + "02" + "01" + "00", await ReadToEndAsync(request));
        await ending;
    }

    // Section "Joining Fetch Range Calculation": type 2 counts back from the group where the subscription started, and type 3 has the first group itself.
    [Theory]
    [InlineData("02" + "00", false)]
    [InlineData("02" + "01", true)]
    [InlineData("02" + "09", true)] // That would be before group 0.
    [InlineData("03" + "05", false)]
    [InlineData("03" + "04", true)]
    public async Task A_fetch_says_where_it_starts(string start, bool isOlder)
    {
        await SubscribeByHandAsync(CreateTrack(objects: 1, out _));

        await OpenAsync("160005" + "02" + start[..2] + "00" + start[2..] + "00");

        string unknown = isOlder ? "810c04ffffffffffffffffff" : ""; // Up to the end of group 4.
        Assert.Equal("0502" + unknown + $"1c{(isOlder ? "00" : "05")}00800101", await ReadToEndAsync(await _client.AcceptStreamAsync(Cancel)));
    }

    // Section "Joining Fetches": INVALID_RANGE (0x11) if the subscription is paused, or if the track had no objects.
    [Theory]
    [InlineData("160005" + "02" + "02" + "00" + "00" + "00", 1, 1000, true, "11")]
    [InlineData("160005" + "02" + "02" + "00" + "00" + "00", 0, 1000, false, "11")]
    [InlineData("160005" + "02" + "03" + "00" + "06" + "00", 1, 1000, false, "11")] // Group 6 hasn't started.
    [InlineData("160007" + "02" + "02" + "00" + "01" + "01" + "2202", 1, 1000, false, "03")] // The newest group first, and then an older one.
    [InlineData("160005" + "02" + "02" + "00" + "00" + "00", 1, 0, false, "03")]
    public async Task A_fetch_that_cant_be_answered_is_refused(string fetch, int objects, int size, bool isPaused, string error)
    {
        await SubscribeByHandAsync(CreateTrack(objects, out _, size), isPaused ? "030009" + "00" + Track + "01" + "1000" : "030007" + "00" + Track + "00");

        Assert.EndsWith(error + "00", await ReadAsync(await OpenAsync(fetch), count: 5), StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_fetch_can_be_cancelled()
    {
        await SubscribeByHandAsync(CreateTrack(objects: 1, out _, size: 1 << 20, length: 100_000)); // More than the stream takes before it's read.
        ITransportStream fetch = await OpenAsync("160005" + "02" + "02" + "00" + "00" + "00");
        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);

        fetch.StopReading(errorCode: 1);

        await _server.LastOpened!.WritingEnded;
        Assert.Equal((ulong)StreamError.Cancelled, (await Assert.ThrowsAsync<QuicException>(() => ReadToEndAsync(stream))).ErrorCode);
    }

    [Theory]
    [InlineData("160005" + "02" + "02" + "04" + "00" + "00", false, "32")] // There never was such a request.
    [InlineData("160005" + "02" + "02" + "00" + "00" + "00", true, "32")] // The subscription is over.
    [InlineData("16000b" + "02" + "01" + Track + "00000000" + "00", false, "03")] // Without a subscription, which isn't supported.
    public async Task Other_fetches_are_refused(string fetch, bool isOver, string error)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft: 18);
        (Publication publication, _) = await AcceptByHandAsync("030007" + "00" + Track + "00");
        if (isOver)
        {
            await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        }

        Task<string> answer = ReadAsync(await OpenAsync(fetch), count: 5);
        await Wait.UntilAsync(() =>
        {
            _time.Advance(TimeSpan.FromSeconds(1)); // It may only be late.
            return answer.IsCompleted;
        });

        Assert.EndsWith(error + "00", await answer, StringComparison.Ordinal);
    }

    // Section "FETCH": "An endpoint that receives a Fetch Type other than 0x1, 0x2 or 0x3 MUST close the session with a PROTOCOL_VIOLATION."
    [Fact]
    public async Task A_fetch_of_an_unknown_type_ends_the_session()
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft: 18);
        await StartAsync();

        await OpenAsync("160005" + "00" + "04" + "00" + "00" + "00");

        Assert.Equal(0x3ul, (await _client.Closed).ErrorCode);
    }

    // Writing to a live track never waits, so it doesn't do the work of dropping a group either.
    [Fact]
    public async Task Giving_up_a_group_leaves_the_work_to_other_threads()
    {
        var connection = new FakeConnection(new TaskCompletionSource<ITransportStream>().Task.WaitAsync); // The other side has no room for another stream.
        var publication = new Publication(connection, new(new WaitingStream(), MoqtDraft.Draft22), trackAlias: 1, new(), largest: null, properties: []);
        var queue = new GroupQueue(TimeProvider.System);
        for (ulong id = 0; id < 100; id++)
        {
            var item = new QueuedObject();
            item.Fill(id, payload: [], since: 0, uses: 1);
            queue.Add(item);
        }

        int writer = Environment.CurrentManagedThreadId, dropped = 0;
        bool isGivingUp = false, wasHere = false;
        Task sending = queue.SendAsync(
            _ => publication.OpenSubgroup(groupId: 0),
            _ =>
            {
                dropped++;
                wasHere |= Volatile.Read(ref isGivingUp) && Environment.CurrentManagedThreadId == writer;
            });

        Volatile.Write(ref isGivingUp, true);
        queue.GiveUp();
        Volatile.Write(ref isGivingUp, false);

        queue.End();
        await sending.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        Assert.Equal(100, dropped);
        Assert.False(wasHere);
    }

    // Section "Delivery Timeouts": the reset says DELIVERY_TIMEOUT, which is 0x2, even if the next object finds out first.
    [Fact]
    public async Task A_group_that_was_given_up_says_so()
    {
        CancellationToken givenUp = default;
        var connection = new FakeConnection(async token =>
        {
            givenUp = token;
            return await _server.OpenStreamAsync(bidirectional: false, priority: 0, token);
        });
        var publication = new Publication(connection, new(new WaitingStream(), MoqtDraft.Draft22), trackAlias: 1, new(), largest: null, properties: []);
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);
        await sender.WriteAsync(0, default);
        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);
        using var hasEnded = new ManualResetEventSlim();
        givenUp.Register(() => hasEnded.Wait(Cancel)); // This runs before the sender's own, which is older.

        try
        {
            sender.GiveUp();
            await sender.WriteAsync(1, default);
            await sender.EndAsync();

            Assert.Equal(0x2ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(stream, count: 1))).ErrorCode);
        }
        finally
        {
            hasEnded.Set();
        }
    }

    // Section "PUBLISH_DONE". TOO_FAR_BEHIND is 0x5.
    [Fact]
    public async Task Only_the_first_reason_for_the_end_counts()
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync(new());
        publication.Over.Register(() => _ = publication.EndAsync(PublishDoneStatus.TrackEnded, "")); // While the first one isn't sent yet.

        await publication.EndAsync((PublishDoneStatus)0x5, "");

        Assert.Equal((PublishDoneStatus)0x5, (await subscription.Done.WaitAsync(Cancel))?.Status);
    }

    // Section "Closing Subgroup Streams": a FIN would say that the group is complete. CANCELLED is 0x1.
    [Fact]
    public async Task A_group_has_no_end_when_the_subscription_ends_first()
    {
        (Publication publication, Subscription subscription) = await SubscribeAsync(new());
        SubgroupSender sender = publication.OpenSubgroup(groupId: 0, endsGroup: true);
        await sender.WriteAsync(0, default);
        SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        Assert.True(await reader.ReadAsync());
        Task ending = Task.CompletedTask;
        publication.Over.Register(() => ending = sender.EndAsync().AsTask()); // This runs before the sender's own, which is older.

        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");

        Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(async () => await reader.ReadAsync())).ErrorCode);
        await ending;
    }

    [Fact]
    public async Task A_fill_in_an_update_is_refused_too()
    {
        (Publication publication, ITransportStream request) = await AcceptByHandAsync("030007" + "00" + Track + "00");
        publication.Includes(new(4, 2));

        await SendAsync(request, "020004" + "02" + "01" + "2300");

        Assert.Equal("070004" + "01" + "09" + "0402", await ReadAsync(request, count: 7));
        ITransportStream fill = await _client.AcceptStreamAsync(Cancel);
        await Assert.ThrowsAsync<QuicException>(() => ReadToEndAsync(fill));
        Assert.Equal([0x05, 0x02], _server.LastOpened!.LastWrite);
        Assert.False(publication.Over.IsCancellationRequested);
    }

    // A subscriber that leaves no room for streams could ask for any number of fills.
    [Fact]
    public async Task Refused_fills_dont_pile_up()
    {
        int count = 0;
        var room = new SemaphoreSlim(0);
        var connection = new FakeConnection(async _ =>
        {
            Interlocked.Increment(ref count);
            await room.WaitAsync(Cancel);
            return await _server.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        });
        ITransportStream request = await OpenAsync("");
        var publication = new Publication(connection, new(await _server.AcceptStreamAsync(Cancel), MoqtDraft.Draft22), trackAlias: 1, new(), largest: new(4, 2), properties: []);
        _ = publication.RunAsync(checkRequestId: _ => { });

        for (int i = 0; i < 5; i++)
        {
            await SendAsync(request, "020004" + "02" + "01" + "2300");
        }

        byte[] answers = new byte[2 * 7]; // The second change waits after its answer, because the first fill still does.
        for (int read = 0; read < answers.Length;)
        {
            read += await request.ReadAsync(answers.AsMemory(read));
        }

        Assert.Equal(1, count);
        room.Release(5);
        for (int i = 0; i < 5; i++)
        {
            await _client.AcceptStreamAsync(Cancel).WaitAsync(TimeSpan.FromSeconds(4), Cancel);
        }
    }

    // Section "Subscription Amplification": a publisher "MAY reject excessive subscriptions with REQUEST_ERROR using the EXCESSIVE_LOAD error code", 0x9.
    [Fact]
    public async Task Only_so_many_requests_can_wait()
    {
        MoqtSession session = await StartAsync();
        var answers = new List<Task<string>>();
        for (ulong i = 0; i <= 1000; i++)
        {
            answers.Add(ReadAsync(await AskAsync(i), count: 100));
        }

        string refusal = await await Task.WhenAny(answers); // Of any of them, because streams can overtake each other.
        Assert.Equal("09" + "83e9", refusal[6..12]); // It can try again after a second.
        await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        await AskAsync(1001);
        Assert.Equal(1000, await session.ReadRequestsAsync(Cancel).Take(1000).CountAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(4), Cancel));

        async Task<ITransportStream> AskAsync(ulong i)
        {
            ITransportStream stream = await OpenAsync("");
            var writer = new MessageWriter();
            new SubscribeMessage(RequestId: 2 * i, s_track, new()).Write(writer, MoqtDraft.Draft22);
            await writer.SendAsync(stream);
            return stream;
        }
    }

    // Section "PUBLISH_DONE": the number of streams has to be right, also when one opens while the subscription ends.
    [Fact]
    public async Task A_stream_that_opens_too_late_isnt_used()
    {
        var isOpen = new TaskCompletionSource();
        var connection = new FakeConnection(async _ =>
        {
            await isOpen.Task; // Just too late to notice that nobody wants the stream any more.
            return await _server.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        });
        ITransportStream request = await _client.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);
        var publication = new Publication(connection, new(await _server.AcceptStreamAsync(Cancel), MoqtDraft.Draft22), trackAlias: 1, new(), largest: null, properties: []);
        ValueTask writing = publication.OpenSubgroup(groupId: 0).WriteAsync(0, new byte[] { 1 });

        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        isOpen.SetResult();
        await writing;

        Assert.Equal("0b0003" + "020000", await ReadAsync(request, count: 100));
        ITransportStream stream = await _client.AcceptStreamAsync(Cancel);
        await Assert.ThrowsAsync<QuicException>(() => ReadAsync(stream, count: 1));
        Assert.Empty(_server.LastOpened!.LastWrite);
    }

    // Section "LARGEST OBJECT Parameter": the largest that was published, whether or not this subscriber took it.
    [Fact]
    public async Task Objects_of_a_stopped_stream_still_count_as_the_largest()
    {
        (Publication publication, ITransportStream request) = await AcceptByHandAsync("030007" + "00" + Track + "00");
        SubgroupSender sender = publication.OpenSubgroup(groupId: 3);
        await sender.WriteAsync(0, new byte[] { 0xaa });
        (await _client.AcceptStreamAsync(Cancel)).StopReading((ulong)StreamError.Cancelled);
        await sender.WriteAsync(1, new byte[] { 0xbb });
        await sender.WriteAsync(2, new byte[] { 0xcc });

        await SendAsync(request, "020002" + "02" + "00");

        Assert.Equal("070004" + "01" + "09" + "0302", await ReadAsync(request, count: 7));
    }

    // Section "GOAWAY": a client has to leave the URI empty.
    [Theory]
    [InlineData("100002" + "0005", true)]
    [InlineData("100003" + "0161" + "05", false)]
    public async Task A_subscriber_can_ask_to_move_its_subscription(string goaway, bool isValid)
    {
        (Publication publication, ITransportStream request) = await AcceptByHandAsync("030007" + "00" + Track + "00");

        await SendAsync(request, goaway);

        if (isValid)
        {
            Assert.Equal(new("", Timeout: 5), await publication.Goaway.WaitAsync(Cancel));
            Assert.False(publication.Over.IsCancellationRequested);
        }
        else
        {
            Assert.Equal(0x3ul, (await _client.Closed.WaitAsync(TimeSpan.FromSeconds(4), Cancel)).ErrorCode);
        }
    }

    // Section "REQUEST_UPDATE": if it fails, the publisher also ends the subscription with UPDATE_FAILED, which is 0x8.
    [Fact]
    public async Task A_change_that_fails_ends_the_subscription()
    {
        (Publication publication, ITransportStream request) = await AcceptByHandAsync("030007" + "00" + Track + "00");

        await SendAsync(request, "020007" + "02" + "01" + "2503000005");

        Assert.StartsWith("05", await ReadAsync(request, count: 3));
        Assert.StartsWith("36", await ReadAsync(request, count: 0x22));
        Assert.StartsWith("0b", await ReadAsync(request, count: 3));
        Assert.Equal("08", await ReadAsync(request, count: 1));
        Assert.True(publication.Over.IsCancellationRequested);
    }

    // Draft 22, section "Graceful Request Stream Closure": after PUBLISH_DONE, the subscriber "SHOULD then send a FIN", and it "MAY FIN" before that.
    [Theory]
    [InlineData("before")]
    [InlineData("after")]
    [InlineData("never")]
    public async Task Disposing_of_a_session_waits_until_the_subscriber_ends_its_request(string whenItDoes)
    {
        MoqtSession session = await StartAsync();
        ITransportStream request = await OpenAsync("030007" + "00" + Track + "00");
        Publication publication = await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(), properties: []);
        if (whenItDoes == "before")
        {
            await request.WriteAsync(default, endStream: true);
        }

        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        Task closing = session.DisposeAsync().AsTask();
        await ReadToEndAsync(request);
        if (whenItDoes != "before")
        {
            _time.Advance(TimeSpan.FromSeconds(4.9));
            Assert.False(closing.IsCompleted);
        }

        if (whenItDoes == "after")
        {
            await request.WriteAsync(default, endStream: true);
        }
        else
        {
            _time.Advance(TimeSpan.FromSeconds(0.1));
        }

        await closing.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    // An error ends the session at once, and so does the end of a session whose tracks go on.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Other_ends_of_a_session_dont_wait_for_subscribers(bool isError)
    {
        MoqtSession session = await StartAsync();
        await OpenAsync("030007" + "00" + Track + "00");
        Publication publication = await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(), properties: []);
        if (isError)
        {
            await publication.EndAsync(PublishDoneStatus.TrackEnded, "");
            await OpenAsync("3f", bidirectional: false); // A stream of an unknown type.
        }
        else
        {
            await session.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        }

        await session.Closed.WaitAsync(TimeSpan.FromSeconds(30), Cancel);
    }

    // Applications call these, so every error has to come from the task that they return.
    [Fact]
    public async Task Errors_come_from_the_task()
    {
        MoqtSession session = await StartAsync();
        await OpenAsync("030007" + "00" + Track + "00");
        SubscribeRequest request = await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel);
        Publication publication = await request.AcceptAsync(new(), properties: []);
        publication.Over.Register(() => throw new InvalidOperationException("A fault of the application."));

        Task ending = publication.EndAsync(PublishDoneStatus.TrackEnded, "");
        Task rejecting = request.RejectAsync(default, reason: null!);

        await Assert.ThrowsAsync<AggregateException>(() => ending);
        await Assert.ThrowsAnyAsync<Exception>(() => rejecting);
    }

    private static async Task SendAsync(ITransportStream stream, string bytes) =>
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream: false);

    private static async Task<string> ReadAsync(ITransportStream stream, int count)
    {
        byte[] bytes = new byte[count];
        return Convert.ToHexStringLower(bytes.AsSpan(0, await stream.ReadAsync(bytes)));
    }

    private static async Task ReadExactlyAsync(ITransportStream stream, int count)
    {
        while (count > 0)
        {
            count -= await stream.ReadAsync(new byte[count]);
        }
    }

    private static async Task<string> ReadToEndAsync(ITransportStream stream)
    {
        string bytes = "";
        while (await ReadAsync(stream, count: 1000) is { Length: > 0 } more)
        {
            bytes += more; // What was written before a reset can still arrive.
        }

        return bytes;
    }

    private async Task<(Publication Publication, Subscription Subscription)> SubscribeAsync(MessageParameters parameters)
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        MoqtSession server = await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel);
        Task<Subscription> subscribing = (await connecting).RequestTrackAsync(s_track, parameters, Cancel);
        Publication publication = await (await server.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(), properties: []);
        return (publication, await subscribing);
    }

    private async Task<(Publication Publication, ITransportStream Request)> AcceptByHandAsync(string subscribe, string properties = "")
    {
        MoqtSession session = await StartAsync();
        await _client.AcceptStreamAsync(Cancel); // The control stream.
        ITransportStream request = await OpenAsync(subscribe);
        Publication publication = await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(), Convert.FromHexString(properties));
        Assert.EndsWith("0100" + properties, await ReadAsync(request, count: 100));
        return (publication, request);
    }

    private async Task<ITransportStream> SubscribeByHandAsync(PublishedTrack track, string subscribe = "030007" + "00" + Track + "00", int draft = 18, Task? room = null)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        MoqtSession session = _session = await StartAsync();
        await _client.AcceptStreamAsync(Cancel); // The control stream.
        ITransportStream request = await OpenAsync(subscribe);
        _server.Room = room ?? Task.CompletedTask;
        await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(track);
        await ReadAsync(request, count: 100);
        return request;
    }

    /// <summary>Starts group 5 of a track that keeps its newest group.</summary>
    private PublishedTrack CreateTrack(int objects, out SubgroupWriter subgroup, int size = 1000, int length = 1)
    {
        var track = new PublishedTrack(s_track) { MaxNewestGroupSize = size, Time = _time };
        subgroup = track.StartSubgroup(new(0, GroupId: 5, SubgroupId: 0, Priority: 128, HasProperties: false, EndsGroup: false, StartsSubgroup: true));
        for (int id = 0; id < objects; id++)
        {
            track.Send(subgroup, (ulong)id, Enumerable.Repeat((byte)1, length).ToArray(), []);
        }

        return track;
    }

    private static SubgroupWriter Start(PublishedTrack track, bool endsGroup, ulong group = 5) =>
        track.StartSubgroup(new(0, group, SubgroupId: 2, Priority: 9, HasProperties: false, endsGroup, StartsSubgroup: true));

    private async Task<MoqtSession> StartAsync()
    {
        await OpenAsync(_client.Draft.HasVariableControlMessageLength ? "af0000" : Setup, bidirectional: false);
        return await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel, new() { Time = _time });
    }

    private async Task<ITransportStream> OpenAsync(string bytes, bool bidirectional = true)
    {
        ITransportStream stream = await _client.OpenStreamAsync(bidirectional, priority: 0, Cancel);
        await SendAsync(stream, bytes);
        return stream;
    }

    /// <summary>These count what all threads allocate, so nothing else can run beside them.</summary>
    [CollectionDefinition(DisableParallelization = true)]
    [Collection(typeof(Alone))]
    public class Alone
    {
#if DEBUG
        [Fact(Skip = "The compiler makes async methods allocate in debug builds.")]
#else
        [Fact]
#endif
        public async Task Publishing_objects_to_several_subscribers_allocates_nothing()
        {
            int left = 0;
            byte[] payload = new byte[1000];
            using var allSent = new AutoResetEvent(false);
            var connection = new FakeConnection(_ => Task.FromResult<ITransportStream>(new TestStream([], atATime: 0, onWrite: length =>
            {
                if (Interlocked.Add(ref left, -length / payload.Length) == 0) // Several objects can leave together, each with a few bytes more.
                {
                    allSent.Set();
                }
            })));
            var track = new PublishedTrack(s_track, Delivery.Live(TimeSpan.FromSeconds(30)));
            var answer = new TaskCompletionSource();
            Task[] subscribing = [.. Enumerable.Range(0, 3).Select(_ => track.AddSubscriberAsync(async (_, properties, _) =>
            {
                await answer.Task;
                return new Publication(connection, new(new WaitingStream(), MoqtDraft.Draft22), trackAlias: 1, new(), largest: null, properties);
            }))];
            GroupWriter group = track.StartGroup();
            await WriteAsync(16); // All of these wait at once, so that there's more memory than one object needs.
            answer.SetResult();
            await Task.WhenAll(subscribing);
            WaitUntilSent();
            await WriteInTurnsAsync(10);
            long before = GC.GetTotalAllocatedBytes(precise: true);

            const int Turns = 1000; // Enough for what the rest of the process allocates meanwhile not to matter.
            await WriteInTurnsAsync(Turns);

            Assert.InRange((GC.GetTotalAllocatedBytes(precise: true) - before) / (Turns * 10), 0, 20);

            async Task WriteInTurnsAsync(int count)
            {
                for (int i = 0; i < count; i++)
                {
                    await WriteAsync(10);
                    WaitUntilSent();
                }
            }

            async ValueTask WriteAsync(int count)
            {
                Volatile.Write(ref left, count * 3); // One of each to each subscriber.
                for (int i = 0; i < count; i++)
                {
                    await group.WriteAsync(payload, Cancel);
                }
            }

            void WaitUntilSent() => Assert.True(allSent.WaitOne(TimeSpan.FromMinutes(1)));
        }
    }

    private sealed class FakeConnection(Func<CancellationToken, Task<ITransportStream>> open) : ITransportConnection
    {
        public MoqtDraft Draft => MoqtDraft.Draft22;

        public int MaxDatagramSize => 1200;

        public ChannelReader<ReadOnlyMemory<byte>> Datagrams => throw new NotSupportedException();

        public DatagramPool Pool => throw new NotSupportedException();

        public Task<ITransportStream> OpenStreamAsync(bool bidirectional, ushort priority, CancellationToken cancellationToken) => open(cancellationToken);

        public Task<ITransportStream> AcceptStreamAsync(CancellationToken cancellationToken) => throw new NotSupportedException();

        public bool TrySendDatagram(ReadOnlySpan<byte> bytes, TimeSpan maxWait) => true;

        public MoqtStatistics GetStatistics() => throw new NotSupportedException();

        public Task<QuicException> CloseAsync(ulong errorCode) => throw new NotSupportedException();
    }
}
