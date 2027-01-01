using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Subscriptions", unless a test names another one. The server is played by hand.
public class SubscriptionTests
{
    private const string Setup = "af000000";
    private const string Track = "010161" + "0162"; // a--b
    private const string Subscribe = "030007" + "00" + Track + "00";
    private const string SubscribeOk = "040002" + "07" + "00";
    private const string Subgroup = "30" + "07" + "03" + "00" + "01aa"; // The first object of group 3.

    private static readonly TrackName s_track = new(["a"], "b");
    private static readonly TimeSpan s_reorderingTimeout = new MoqtOptions().ReorderingTimeout;
    private static readonly TimeSpan s_drainTimeout = s_reorderingTimeout / 2; // Another time, so that a test knows what is waiting.

    private readonly TestClock _time = new();
    private InMemoryConnection _client;
    private InMemoryConnection _server;

    public SubscriptionTests() => (_client, _server) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Section "Bidirectional Request Streams": "Each endpoint increments its Request ID by 2 for each new request."
    [Theory]
    [InlineData(false, "00", "02")]
    [InlineData(true, "01", "03")]
    public async Task Each_request_has_its_own_stream_and_number(bool isServer, string first, string second)
    {
        MoqtSession session = await StartAsync(isServer);

        foreach (string id in new[] { first, second })
        {
            Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);
            ITransportStream request = await AcceptRequestAsync("030007" + id + Subscribe[8..]);
            await SendAsync(request, "040006" + id + "010809" + "0e05");

            SubscribeOkMessage answer = (await subscribing).Answer;
            Assert.Equal((Convert.ToUInt64(id, 16), (ulong?)9), (answer.TrackAlias, answer.Parameters.Expires));
        }
    }

    [Theory]
    [InlineData("050005" + "1000" + "026e6f", RequestError.DoesNotExist, null)]
    [InlineData("050004" + "0983e9" + "00", RequestError.ExcessiveLoad, 1)] // Section "REQUEST_ERROR": "The minimum time (in milliseconds) [...] plus one".
    [InlineData("", RequestError.InternalError, null)] // Section "Graceful Request Stream Closure": ending it too early.
    public async Task A_request_can_fail_while_the_session_goes_on(string answer, RequestError error, int? retrySeconds)
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);

        ITransportStream request = await AcceptRequestAsync(Subscribe);

        await SendAsync(request, answer, endStream: true);

        RequestException refusal = await Assert.ThrowsAsync<RequestException>(() => subscribing);
        Assert.Equal((error, retrySeconds), (refusal.Error, (int?)refusal.RetryInterval?.TotalSeconds));
        Assert.Equal(0, await ReadAsync(request));
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Request Cancellation and Rejection": whoever answers can also stop reading, which doesn't hide the answer.
    [Fact]
    public async Task A_refusal_keeps_its_reason_when_the_other_side_stops_reading()
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);
        ITransportStream request = await AcceptRequestAsync(Subscribe);

        await StopReadingAsync(request);
        await SendAsync(request, "050005" + "1000" + "026e6f", endStream: true);

        Assert.Equal(RequestError.DoesNotExist, (await Assert.ThrowsAsync<RequestException>(() => subscribing)).Error);
        Assert.False(session.Closed.IsCompleted);
    }

    [Fact]
    public async Task An_answer_is_read_even_if_the_request_couldnt_be_sent()
    {
        var request = new RequestStream(await _client.OpenStreamAsync(bidirectional: true, priority: 0, Cancel), MoqtDraft.Draft22);
        ITransportStream other = await _server.AcceptStreamAsync(Cancel);
        await StopReadingAsync(other);
        await SendAsync(other, "050005" + "1000" + "026e6f");

        await request.SendAsync(writer => new SubscribeMessage(0, s_track, new()).Write(writer, MoqtDraft.Draft22));

        Assert.Equal(RequestErrorMessage.Type, (await request.ReadAsync()).Type);
    }

    // An application can ask for a parameter that the message can't have, and then has to be able to turn the request down.
    [Fact]
    public async Task Nothing_is_sent_of_a_message_that_cant_be_written()
    {
        var request = new RequestStream(await _client.OpenStreamAsync(bidirectional: true, priority: 0, Cancel), MoqtDraft.Draft22);

        await Assert.ThrowsAsync<NotSupportedException>(() => request.SendAsync(
            writer => new SubscribeOkMessage(7, new() { SubscriberPriority = 5 }, []).Write(writer, MoqtDraft.Draft22), endStream: true));
        await request.SendAsync(new RequestErrorMessage(RequestError.DoesNotExist, "no").Write, endStream: true);

        Assert.Equal(0, await ReadAsync(await AcceptRequestAsync("050005" + "1000" + "026e6f")));
    }

    // Section "PUBLISH": a publisher can send objects "possibly before PUBLISH_OK". Draft 18 lets the answer say how they're sent.
    [Theory]
    [InlineData(22, "070003" + "010809")]
    [InlineData(18, "070005" + "020809" + "1805")]
    public async Task An_offered_track_can_be_accepted(int draft, string answer)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        MoqtSession session = await StartAsync();
        ITransportStream request = await OfferAsync("01" + Track + "07" + "01090402" + "0e05");
        await OpenAsync(Subgroup, endStream: true);

        PublishRequest offer = await session.ReadOffersAsync(Cancel).FirstAsync(Cancel);
        Assert.Equal((s_track, new Location(4, 2)), (offer.Message.Track, offer.Message.Parameters.LargestObject!.Value));
        Subscription subscription = await offer.TakeAsync(new() { Expires = 9, SubscriberPriority = draft == 18 ? 5 : null });

        Assert.Equal([0x0e, 0x05], subscription.Answer.Properties);
        Assert.Equal(answer, await ReadHexAsync(request));
        Assert.True(await (await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel)).ReadAsync());
        await SendAsync(request, "0b0003" + "020100", endStream: true);
        Assert.Equal(0, await subscription.ReadSubgroupsAsync(Cancel).CountAsync(Cancel));
        Assert.Equal(PublishDoneStatus.TrackEnded, (await subscription.Done)?.Status);
    }

    // Section "Subgroup Header": with these types, the subgroup's number is "the Object ID of the first Object transmitted in this Subgroup".
    [Fact]
    public async Task A_subgroup_can_be_named_after_its_first_object()
    {
        (_, Subscription subscription, _) = await SubscribeAsync();

        await OpenAsync("32" + "0705" + "03" + "01aa", endStream: true);

        SubgroupReader subgroup = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        Assert.True(await subgroup.ReadAsync());
        Assert.Equal((3ul, 3ul), (subgroup.Subgroup, subgroup.ObjectId));
    }

    // Draft 23, section "Parameters on SUBSCRIBE_TRACKS": "include FILL_PARAMETERS [...] in a REQUEST_UPDATE following PUBLISH_OK". If the publisher refuses that,
    // it ends the subscription, and a relay doesn't wait for the older objects any more.
    [Theory]
    [InlineData("01090402", "01" + "2304" + "01210101")]
    [InlineData("02090402" + "0700", "02" + "1001" + "1304" + "01210101")] // The track was offered paused, so the same message lets it go on.
    public async Task A_relay_asks_for_the_beginning_after_it_has_accepted(string offered, string asked)
    {
        MoqtSession session = await StartAsync();
        ITransportStream request = await OfferAsync("01" + Track + "07" + offered);

        Subscription subscription = await (await session.ReadOffersAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(Delivery.Complete, wantsMissed: true);

        string expected = "070001" + "00" + $"02{1 + (asked.Length / 2):x4}00{asked}";
        string sent = "";
        while (sent.Length < expected.Length)
        {
            sent += await ReadHexAsync(request);
        }

        Assert.Equal(expected, sent);
        await SendAsync(request, "050005" + "3600" + "026e6f" + "0b0003" + "080000", endStream: true);
        Assert.Null(await subscription.Missed!.WaitAsync(TimeSpan.FromSeconds(4), Cancel)); // The session's clock stands still.
    }

    // Section "PUBLISH": the subscriber should "abandon reading any publisher initiated streams". UNINTERESTED is 0x20.
    [Fact]
    public async Task An_offered_track_can_be_turned_down()
    {
        MoqtSession session = await StartAsync();
        ITransportStream request = await OfferAsync("01" + Track + "07" + "00");
        ITransportStream early = await OpenAsync(Subgroup);

        await (await session.ReadOffersAsync(Cancel).FirstAsync(Cancel)).RejectAsync(RequestError.Uninterested, "no");

        Assert.Equal("050005" + "2000" + "026e6f", await ReadHexAsync(request));
        Assert.Equal(0, await ReadAsync(request));
        await Assert.ThrowsAsync<QuicException>(() => WriteForeverAsync(early).WaitAsync(TimeSpan.FromSeconds(4), Cancel));
        await AssertRefusedAsync(Subgroup);

        await OfferAsync("03" + "010161" + "0163" + "07" + "00"); // Now another track can have the alias.
        Assert.Equal(new(["a"], "c"), (await session.ReadOffersAsync(Cancel).FirstAsync(Cancel)).Message.Track);
    }

    // Sections "Mandatory Track Properties", "Session-Level Tracks and Namespaces" and "Track Alias".
    [Theory]
    [InlineData("03" + Track + "08" + "00" + "c04000" + "00", 0x33, null)]
    [InlineData("03" + "01082e73657373696f6e" + "0162" + "08" + "00", 0x10, null)]
    [InlineData("03" + Track + "07" + "00", 0x0, null)] // The same track under the same alias, which we can't tell apart.
    [InlineData("03" + "010161" + "0163" + "07" + "00", null, 0x5ul)]
    [InlineData("01" + "010161" + "0163" + "08" + "00", null, 0x4ul)]
    public async Task Some_offers_never_reach_the_application(string offer, int? refusal, ulong? code)
    {
        MoqtSession session = await StartAsync();
        await OfferAsync("01" + Track + "07" + "00");
        await session.ReadOffersAsync(Cancel).FirstAsync(Cancel);

        ITransportStream request = await OfferAsync(offer);

        if (refusal is { } error)
        {
            Assert.Equal($"{error:x2}", (await ReadHexAsync(request))[6..8]);
            Assert.False(session.Closed.IsCompleted);
        }

        Assert.Equal(code, code is null ? null : (ulong)Assert.IsType<SessionException>(await session.Closed.WaitAsync(TimeSpan.FromSeconds(4), Cancel)).Error);
    }

    // Section "GOAWAY": there are no new requests after one, but a subscription can still change, and takes the next request ID for that.
    [Fact]
    public async Task A_request_after_a_goaway_takes_no_number()
    {
        Task<MoqtSession> starting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel);
        await _server.AcceptStreamAsync(Cancel);
        ITransportStream control = await OpenAsync(Setup);
        MoqtSession session = await starting;
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);
        ITransportStream request = await AcceptRequestAsync(Subscribe);
        await SendAsync(request, SubscribeOk);
        Subscription subscription = await subscribing;
        await SendAsync(control, "100002" + "0000");
        await session.Goaway;
        await Assert.ThrowsAsync<RequestException>(() => session.RequestTrackAsync(new(["a"], "c"), new(), Cancel));

        _ = subscription.UpdateAsync(new());

        Assert.Equal("020002" + "02" + "00", await ReadHexAsync(request));
    }

    // Draft 18, section "Subscriptions": an endpoint has "at most one acting as a subscriber". DUPLICATE_SUBSCRIPTION is 0x19.
    [Theory]
    [InlineData(18, true)]
    [InlineData(18, false)]
    [InlineData(22, true)]
    public async Task A_track_that_there_is_a_subscription_to_cant_be_offered_in_draft_18(int draft, bool isOffered)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        MoqtSession session;
        if (isOffered)
        {
            session = await StartAsync();
            await OfferAsync("01" + Track + "07" + "00");
            await session.ReadOffersAsync(Cancel).FirstAsync(Cancel);
        }
        else
        {
            (session, _, _) = await SubscribeAsync();
        }

        ITransportStream request = await OfferAsync("03" + Track + "08" + "00");

        if (draft == 18)
        {
            Assert.StartsWith("19", (await ReadHexAsync(request))[6..]);
        }
        else
        {
            Assert.Equal(8ul, (await session.ReadOffersAsync(Cancel).FirstAsync(Cancel)).Message.TrackAlias);
        }

        Assert.False(session.Closed.IsCompleted);
    }

    // The same section: if there is an offer while a SUBSCRIBE waits for its answer, that has to be over "before sending PUBLISH_OK".
    [Theory]
    [InlineData(18, false)]
    [InlineData(18, true)]
    [InlineData(22, false)]
    public async Task Accepting_an_offer_ends_a_request_for_the_same_track_in_draft_18(int draft, bool isAnswered)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);
        ITransportStream asked = await AcceptRequestAsync(Subscribe);
        ITransportStream offered = await OfferAsync("01" + Track + "08" + "00");
        PublishRequest offer = await session.ReadOffersAsync(Cancel).FirstAsync(Cancel);
        if (isAnswered)
        {
            await Record.ExceptionAsync(() => SendAsync(asked, SubscribeOk)); // Which it shouldn't have been by now, so it can be refused at once.
            await Assert.ThrowsAsync<MoqtException>(() => subscribing);
        }

        await offer.TakeAsync(new());

        Assert.StartsWith("07", await ReadHexAsync(offered));
        if (draft == 18)
        {
            Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(asked))).ErrorCode);
            Assert.Equal(isAnswered, await Record.ExceptionAsync(() => subscribing) is not RequestException { Error: RequestError.DuplicateSubscription });
        }
        else
        {
            await SendAsync(asked, SubscribeOk);
            await subscribing;
        }

        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Request Cancellation and Rejection". CANCELLED is 0x1.
    [Fact]
    public async Task Giving_up_on_an_answer_cancels_the_request()
    {
        using var giveUp = new CancellationTokenSource();
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), giveUp.Token);
        ITransportStream request = await AcceptRequestAsync(Subscribe);

        await giveUp.CancelAsync();

        Assert.Equal(giveUp.Token, (await Assert.ThrowsAnyAsync<OperationCanceledException>(() => subscribing)).CancellationToken);
        Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(request))).ErrorCode);
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Mandatory Track Properties": types 0x4000 to 0x7FFF. "the subscriber MUST cancel the subscription".
    [Theory]
    [InlineData("040006" + "0700" + "bfff" + "01aa", false)]
    [InlineData("040006" + "0700" + "c04000" + "00", true)]
    [InlineData("040007" + "0700" + "c07fff" + "01aa", true)]
    [InlineData("040006" + "0700" + "c08000" + "00", false)]
    [InlineData("040007" + "0700" + "c0401d" + "01aa", false)] // A grease value in the mandatory range isn't mandatory.
    public async Task A_track_with_a_mandatory_property_is_cancelled(string answer, bool isMandatory)
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);
        ITransportStream request = await AcceptRequestAsync(Subscribe);

        await SendAsync(request, answer);

        Assert.Equal(isMandatory, await Record.ExceptionAsync(() => subscribing) is MoqtException);
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Track and Object Properties": a repeated known property is malformed, but the offer alone fails and the session goes on.
    [Fact]
    public async Task A_repeated_property_in_an_offer_is_refused_without_closing()
    {
        MoqtSession session = await StartAsync();

        ITransportStream request = await OfferAsync("01" + Track + "07" + "00" + "0e050005"); // DEFAULT_PUBLISHER_PRIORITY twice.
        string answer = await ReadHexAsync(request);

        Assert.Equal("05", answer[..2]); // A REQUEST_ERROR,
        Assert.Equal("00", answer[6..8]); // with INTERNAL_ERROR, after its two-byte length.
        await OfferAsync("03" + "010161" + "0163" + "08" + "00"); // The session still takes the next offer.
        Assert.Equal(new(["a"], "c"), (await session.ReadOffersAsync(Cancel).FirstAsync(Cancel)).Message.Track);
        Assert.False(session.Closed.IsCompleted);
    }

    // The same answering a subscription: a repeated property fails only that request.
    [Fact]
    public async Task A_repeated_property_in_an_answer_fails_the_subscription()
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);
        ITransportStream request = await AcceptRequestAsync(Subscribe);

        await SendAsync(request, "040006" + "0700" + "0e100010"); // DEFAULT_PUBLISHER_PRIORITY twice.

        await Assert.ThrowsAsync<MalformedTrackException>(() => subscribing);
        Assert.False(session.Closed.IsCompleted);
    }

    [Fact]
    public async Task Cancelling_a_subscription_ends_it()
    {
        (_, Subscription subscription, ITransportStream request) = await SubscribeAsync();

        subscription.Cancel();

        Assert.Null(await subscription.Done.WaitAsync(Cancel));
        Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(request))).ErrorCode);
    }

    // Section "PUBLISH_DONE": the subscriber "SHOULD send STOP_SENDING on all streams related to the subscription when it deletes subscription state".
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Cancelling_a_subscription_stops_all_its_streams(bool isDone)
    {
        (_, Subscription subscription, ITransportStream request) = await SubscribeAsync();
        ITransportStream[] streams = [await OpenAsync(Subgroup), await OpenAsync(Subgroup)];
        SubgroupReader subgroup = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        Assert.True(await subgroup.ReadAsync());
        if (isDone)
        {
            await SendAsync(request, "0b0003" + "020300", endStream: true);
            await subscription.Done;
        }

        subscription.Cancel();

        foreach (ITransportStream stream in streams)
        {
            await Assert.ThrowsAsync<QuicException>(() => WriteForeverAsync(stream).WaitAsync(TimeSpan.FromSeconds(4), Cancel));
        }

        await Assert.ThrowsAsync<QuicException>(async () => await subgroup.ReadAsync());
        Assert.Equal(0, await subscription.ReadSubgroupsAsync(Cancel).CountAsync(Cancel));
    }

    // Drafts 18 and 22, section "Resource Exhaustion": "The publisher and subscriber MUST cancel a stream [...] after reaching a resource limit."
    // Over QUIC, the other side can't have 1000 streams open at once, but those that it has reset can still wait here.
    [Theory]
    [InlineData("30" + "07" + "03" + "00" + "01aa")] // For the application to read them.
    [InlineData("30" + "08" + "03" + "00" + "01aa")] // For an answer that names their alias.
    public async Task Only_so_many_streams_can_wait(string subgroup)
    {
        (MoqtSession session, Subscription subscription, _) = await SubscribeAsync();
        ITransportStream[] streams = await Task.WhenAll(Enumerable.Range(0, 1001).Select(_ => _server.OpenStreamAsync(bidirectional: false, priority: 0, Cancel)));
        foreach (ITransportStream stream in streams)
        {
            await Record.ExceptionAsync(() => SendAsync(stream, subgroup)); // One too many can be refused while this is still being written.
        }

        await Task.WhenAny(streams.Select(s => s.WritingEnded)).WaitAsync(TimeSpan.FromSeconds(4), Cancel);

        int refused = 0; // Any of them, because they can overtake each other.
        foreach (ITransportStream stream in streams)
        {
            refused += await Record.ExceptionAsync(() => SendAsync(stream, "00" + "01bb")) is null ? 0 : 1;
        }

        Assert.InRange(refused, 1, 2); // The control stream can count too.
        Assert.False(session.Closed.IsCompleted);
        Assert.False(subscription.Done.IsCompleted);
    }

    // The section "Subscription Amplification" has EXCESSIVE_LOAD for this, which is 0x9.
    [Theory]
    [InlineData(1000, 1000, "83e9")]
    [InlineData(2, 0, "01")]
    [InlineData(1, Timeout.Infinite, "00")] // Never again.
    public async Task Only_so_many_offers_can_wait(int count, int retryAfter, string retryInterval)
    {
        MoqtSession session = await StartAsync(options: new()
        {
            AcceptsOffers = true,
            MaxPendingRequests = count,
            RetryAfter = TimeSpan.FromMilliseconds(retryAfter),
            ReorderingTimeout = TimeSpan.Zero,
        });
        var answers = new List<Task<string>>();
        for (ulong i = 0; i <= (ulong)count; i++)
        {
            answers.Add(ReadHexAsync(await OfferNextAsync(i)));
        }

        string refusal = await await Task.WhenAny(answers); // Of any of them, because streams can overtake each other.
        Assert.StartsWith("09" + retryInterval, refusal[6..]);
        PublishRequest[] offers = await session.ReadOffersAsync(Cancel).Take(count).ToArrayAsync(Cancel);
        Task<PublishRequest> next = session.ReadOffersAsync(Cancel).FirstAsync(Cancel).AsTask();
        await offers[0].RejectAsync(RequestError.Uninterested, "");
        for (ulong i = (ulong)count + 1; !next.IsCompleted; i++) // Nothing tells when the session has noticed the end, so it can still refuse some.
        {
            Task<string> another = ReadHexAsync(await OfferNextAsync(i));
            await Task.WhenAny(next, another);
        }

        await next;
    }

    // Requests wait for the other side's setup message, and then all go on at once.
    [Fact]
    public async Task Offers_that_come_together_cant_pass_the_limit()
    {
        Task<MoqtSession> starting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel, new() { AcceptsOffers = true, MaxPendingRequests = 1 });
        await _server.AcceptStreamAsync(Cancel);
        var answers = new List<Task<string>>();
        for (ulong i = 0; i < 100; i++)
        {
            answers.Add(ReadHexAsync(await OfferNextAsync(i)));
        }

        await OpenAsync(Setup);
        MoqtSession session = await starting;

        Task<PublishRequest> second = session.ReadOffersAsync(Cancel).Skip(1).FirstAsync(Cancel).AsTask();
        await Task.WhenAny(second, Task.WhenEach(answers).Take(99).ToArrayAsync(Cancel).AsTask());
        Assert.False(second.IsCompleted);
    }

    // Section "Request Cancellation and Rejection" lets the publisher reset the request, but doesn't say what happens to objects that have arrived.
    // They're kept, as after a PUBLISH_DONE. A browser that closes its session resets the streams too, and that can arrive before the session's end does.
    // Section "Graceful Request Stream Closure": with only a FIN, the request has failed.
    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task Objects_outlive_a_request_that_the_publisher_breaks_off(bool isReset, bool isLate)
    {
        (_, Subscription subscription, ITransportStream request) = await SubscribeAsync(new MoqtOptions { Time = _time });
        if (!isLate)
        {
            await OpenAsync(Subgroup, endStream: true);
            await Wait.UntilAsync(() => subscription.Unread.Subgroups == 1);
        }

        if (isReset)
        {
            request.Reset((ulong)StreamError.Cancelled);
        }
        else
        {
            await request.WriteAsync(default, endStream: true);
        }

        Assert.Null(await subscription.Done.WaitAsync(Cancel));
        if (isLate)
        {
            await OpenAsync(Subgroup, endStream: true);
            await Wait.UntilAsync(() => subscription.Unread.Subgroups == 1);
        }

        await _time.WaitForTimerAsync(s_reorderingTimeout); // Nothing says how many streams there are, but much later than this, none will come.
        _time.Advance(s_reorderingTimeout);
        SubgroupReader subgroup = Assert.Single(await subscription.ReadSubgroupsAsync(Cancel).ToListAsync(Cancel));
        Assert.True(await subgroup.ReadAsync());
    }

    // Section "PUBLISH_DONE": "The subscriber MAY dispense with a timer if it unsubscribed".
    [Fact]
    public async Task A_cancelled_subscription_is_soon_forgotten()
    {
        var request = new RequestStream(await _client.OpenStreamAsync(bidirectional: true, priority: 0, Cancel), MoqtDraft.Draft22);
        byte[] tenSeconds = [0x02, 0xa7, 0x10];
        var subscription = new Subscription(request, s_track, new(TrackAlias: 7, new(), tenSeconds), MoqtDraft.Draft22, () => 0, new(), new(256), new() { ReorderingTimeout = TimeSpan.Zero });

        subscription.Cancel();

        await subscription.RunAsync(checkRequestId: null, noMoreStreams: Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(2), Cancel);
    }

    // A live track can have a stream for each group, for as long as the subscription lasts.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Streams_that_are_over_dont_pile_up(bool isReset)
    {
        (_, Subscription subscription, _) = await SubscribeAsync();

        WeakReference subgroup = await ReadToEndAsync();
        for (int i = 0; i < 50 && subgroup.IsAlive; i++)
        {
            await Task.Delay(10, Cancel);
            GC.Collect();
        }

        Assert.False(subgroup.IsAlive);
        Assert.False(subscription.Done.IsCompleted);

        async Task<WeakReference> ReadToEndAsync()
        {
            ITransportStream stream = await OpenAsync(Subgroup, endStream: !isReset);
            SubgroupReader reader = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
            Assert.True(await reader.ReadAsync());
            if (isReset)
            {
                stream.Reset((ulong)StreamError.Cancelled);
            }

            Assert.Equal(isReset, await Record.ExceptionAsync(async () => Assert.False(await reader.ReadAsync())) is QuicException);
            return new(reader);
        }
    }

    // Section "PUBLISH_DONE". A subscription's state can change before it, which only draft 22 tells about.
    [Fact]
    public async Task The_publisher_says_why_it_ends_a_subscription()
    {
        (_, Subscription subscription, ITransportStream request) = await SubscribeAsync();

        await SendAsync(request, "220003" + "011000" + "0b0006" + "0205" + "03656e64", endStream: true);

        Assert.Equal(new(PublishDoneStatus.TrackEnded, StreamCount: 5, "end"), await subscription.Done.WaitAsync(Cancel));
        await _time.WaitForTimerAsync(s_drainTimeout);
        _time.Advance(s_drainTimeout);
        Assert.Equal(0, await ReadAsync(request)); // This side ends its half too, though the streams never came.
    }

    // Section "GOAWAY": on a request's stream it's about that request, and "does not impact subscription state". It can overtake the answer.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_publisher_can_ask_to_move_one_subscription(bool isEarly)
    {
        const string Goaway = "100003" + "0162" + "05";
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);
        ITransportStream request = await AcceptRequestAsync(Subscribe);

        await SendAsync(request, isEarly ? Goaway + SubscribeOk : SubscribeOk + Goaway);

        Subscription subscription = await subscribing;
        Assert.Equal(new("b", Timeout: 5), await subscription.Goaway.WaitAsync(Cancel));
        Assert.False(session.Goaway.IsCompleted);
        await SendAsync(request, "0b0003" + "020000", endStream: true);
        Assert.Equal(PublishDoneStatus.TrackEnded, (await subscription.Done.WaitAsync(Cancel))?.Status);
    }

    // Section "Pausing Subscriptions": with FORWARD, which is 0x10. Each REQUEST_UPDATE has a request ID of its own.
    [Fact]
    public async Task A_subscription_can_be_paused_and_resumed()
    {
        (_, Subscription subscription, ITransportStream request) = await SubscribeAsync();

        Task<MessageParameters> pausing = subscription.UpdateAsync(new() { Forward = false });
        Assert.Equal("020004" + "02" + "01" + "1000", await ReadHexAsync(request));
        Task<MessageParameters> resuming = subscription.UpdateAsync(new() { Forward = true });
        Task<string> second = ReadHexAsync(request);
        Assert.False(pausing.IsCompleted);

        // Section "MAX_REQUEST_UPDATES": a publisher can allow as few as one at a time.
        Assert.False(second.IsCompleted);
        await SendAsync(request, "070004" + "01" + "09" + "0402");
        Assert.Equal(new Location(4, 2), (await pausing).LargestObject);
        Assert.Equal("020004" + "04" + "01" + "1001", await second);
        await SendAsync(request, "070001" + "00");
        Assert.Null((await resuming).LargestObject);
        Assert.False(subscription.Done.IsCompleted);
    }

    // Section "REQUEST_UPDATE": "The sender of a request (SUBSCRIBE, PUBLISH, ...)" can change it, and gets exactly one answer.
    // That can cross with a change from the subscriber.
    [Theory]
    [InlineData(22)]
    [InlineData(18)]
    public async Task A_publisher_can_change_its_offer(int draft)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        MoqtSession session = await StartAsync();
        ITransportStream request = await OfferAsync("01" + Track + "07" + "00");
        Subscription subscription = await (await session.ReadOffersAsync(Cancel).FirstAsync(Cancel)).TakeAsync(new());
        await ReadHexAsync(request);

        Task<MessageParameters> pausing = subscription.UpdateAsync(new() { Forward = false });
        Assert.Equal("020004" + "00" + "01" + "1000", await ReadHexAsync(request));
        await SendAsync(request, "020007" + "03" + "01" + "0303" + "0301aa"); // With a new AUTHORIZATION_TOKEN.
        Assert.Equal("070001" + "00", await ReadHexAsync(request));
        Assert.False(pausing.IsCompleted);
        await SendAsync(request, "070001" + "00" + "020002" + "05" + "00");
        await pausing;
        Assert.Equal("070001" + "00", await ReadHexAsync(request));

        if (draft == 22)
        {
            await SendAsync(request, "020007" + "07" + "01" + "2503000005"); // Section "Range Filters": "from the subscriber only". INVALID_FILTER is 0x36.
            Assert.Equal("36", (await ReadHexAsync(request))[6..8]);
        }

        await SendAsync(request, "020002" + "05" + "00"); // Section "Request ID": INVALID_REQUEST_ID is 0x4.
        Assert.Equal(0x4ul, (ulong)Assert.IsType<SessionException>(await session.Closed.WaitAsync(TimeSpan.FromSeconds(4), Cancel)).Error);
    }

    // Section "Updating Subscriptions": if it fails, "the publisher MUST also terminate the subscription", with UPDATE_FAILED, which is 0x8.
    [Theory]
    [InlineData("050005" + "3600" + "026e6f" + "0b0003" + "080000", RequestError.InvalidFilter)]
    [InlineData("0b0003" + "020000", RequestError.InternalError)]
    [InlineData("", RequestError.InternalError)]
    public async Task A_change_can_fail(string answer, object error)
    {
        (MoqtSession session, Subscription subscription, ITransportStream request) = await SubscribeAsync();
        Task<MessageParameters>[] changes = [subscription.UpdateAsync(new()), subscription.UpdateAsync(new())];
        await ReadHexAsync(request);

        await SendAsync(request, answer, endStream: true);

        Assert.Equal(error, (await Assert.ThrowsAsync<RequestException>(() => changes[0])).Error);
        await Assert.ThrowsAsync<RequestException>(() => changes[1].WaitAsync(TimeSpan.FromSeconds(4), Cancel));
        await subscription.Done;
        await Assert.ThrowsAsync<RequestException>(() => subscription.UpdateAsync(new()));
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Redirect Structure": "If a server receives a Redirect with a non-zero Connect URI Length it MUST close the session".
    [Theory]
    [InlineData(false, "05000a" + "340000" + "0161" + "0101610162", false)]
    [InlineData(true, "05000a" + "340000" + "0161" + "0101610162", true)]
    [InlineData(true, "050009" + "340000" + "00" + "0101610162", false)] // To another track, on this session.
    public async Task Only_a_client_can_be_sent_to_another_uri(bool isServer, string answer, bool isViolation)
    {
        MoqtSession session = await StartAsync(isServer);
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);

        await SendAsync(await _server.AcceptStreamAsync(Cancel), answer);

        Assert.Equal(isViolation, await Record.ExceptionAsync(() => subscribing) is SessionException);
    }

    [Theory]
    [InlineData("", "0b0003" + "020500", 0x303)] // No answer before the end.
    [InlineData("", "220001" + "00", 0x303)] // Nor before a change of the state.
    [InlineData("", "040001" + "07", 0x300)] // An answer that stops too early.
    [InlineData(SubscribeOk, SubscribeOk, 0x303)] // A second answer.
    [InlineData(SubscribeOk, "0b0001" + "02", 0x300)]
    [InlineData(SubscribeOk, "020002" + "01" + "00", 0x303)] // Only the subscriber can change what it asked for.
    [InlineData(SubscribeOk, "070001" + "00", 0x303)] // An answer to nothing.
    [InlineData(SubscribeOk, "050003" + "000000", 0x303)]
    [InlineData(SubscribeOk, "100002" + "0000" + "100002" + "0000", 0x303)] // Section "GOAWAY": more than one.
    public async Task Breaking_a_rule_closes_the_session(string before, string bytes, ulong code)
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);

        await SendAsync(await AcceptRequestAsync(Subscribe), before + bytes);

        Assert.Equal(code, Assert.IsType<SessionException>(await session.Closed.WaitAsync(Cancel)).ErrorCode);
        Assert.Equal(before == "", await Record.ExceptionAsync(() => subscribing) is SessionException);
        if (before != "")
        {
            Assert.Equal(0, await (await subscribing).ReadSubgroupsAsync(Cancel).CountAsync(Cancel));
        }
    }

    // Section "Track Alias": "Objects can be sent before the Subscriber knows the Track Alias".
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Objects_reach_their_subscription(bool isEarly)
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);
        ITransportStream request = await AcceptRequestAsync(Subscribe);
        if (!isEarly)
        {
            await SendAsync(request, SubscribeOk);
            await subscribing;
        }

        await OpenAsync(Subgroup, endStream: true);
        if (isEarly)
        {
            await SendAsync(request, SubscribeOk);
        }

        SubgroupReader subgroup = await (await subscribing).ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        byte[] payload = new byte[2];
        Assert.Equal(3ul, subgroup.Header.GroupId);
        Assert.True(await subgroup.ReadAsync());
        Assert.Equal(1, await subgroup.ReadPayloadAsync(payload));
        Assert.Equal(0xaa, payload[0]);
        Assert.False(await subgroup.ReadAsync());
    }

    // Draft 22, section "Track Alias": "The Subscriber can assume the Track Alias is reused until told otherwise, in order to avoid missing Objects."
    [Theory]
    [InlineData(true, SubscribeOk, true)]
    [InlineData(false, SubscribeOk, true)]
    [InlineData(true, "040002" + "08" + "00", false)]
    [InlineData(true, "050003" + "100000", false)]
    public async Task Early_objects_can_have_the_alias_of_an_older_subscription(bool isCancelled, string answer, bool isNew)
    {
        (MoqtSession session, Subscription old, ITransportStream request) = await SubscribeAsync();
        if (isCancelled)
        {
            old.Cancel();
        }
        else
        {
            await SendAsync(request, "0b0003" + "020000", endStream: true);
            Assert.Equal(0, await old.ReadSubgroupsAsync(Cancel).CountAsync(Cancel));
        }

        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);
        request = await _server.AcceptStreamAsync(Cancel);
        ITransportStream stream = await OpenAsync(Subgroup);
        await Wait.UntilAsync(() => ((InMemoryStream)stream).Unread == 0);
        await SendAsync(request, answer);

        if (isNew)
        {
            await (await subscribing).ReadSubgroupsAsync(Cancel).FirstAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(2), Cancel);
        }
        else
        {
            await Assert.ThrowsAsync<QuicException>(() => WriteForeverAsync(stream).WaitAsync(TimeSpan.FromSeconds(2), Cancel));
        }
    }

    // Section "Session initialization": "the data SHOULD be buffered until both control streams arrive".
    [Fact]
    public async Task Objects_can_arrive_before_the_control_stream()
    {
        await OpenAsync(Subgroup, endStream: true);
        (_, Subscription subscription, _) = await SubscribeAsync();

        Assert.True(await (await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel)).ReadAsync());
    }

    // Section "PUBLISH_DONE": the number of streams says when everything is there. It can be unknown.
    [Theory]
    [InlineData("0b0003" + "020200", true)]
    [InlineData("0b000b" + "02ffffffffffffffffff00", false)]
    [InlineData("0b0003" + "020900", false)]
    public async Task A_subscription_ends_after_its_last_stream(string done, bool isKnown)
    {
        (MoqtSession session, Subscription subscription, ITransportStream request) = await SubscribeAsync();
        await OpenAsync(Subgroup, endStream: true);
        await SendAsync(request, done, endStream: true);
        await subscription.Done;
        await OpenAsync(Subgroup, endStream: true);

        await Wait.UntilAsync(() => subscription.Unread.Subgroups == 2);
        if (!isKnown)
        {
            await _time.WaitForTimerAsync(s_drainTimeout);
            Assert.False(subscription.IsComplete);
            _time.Advance(s_drainTimeout);
        }

        Assert.Equal(2, await subscription.ReadSubgroupsAsync(Cancel).CountAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "PUBLISH_DONE": the subscriber waits "at least the larger of SUBGROUP_DELIVERY_TIMEOUT or OBJECT_DELIVERY_TIMEOUT", which are 0x6 and 0x2.
    [Theory]
    [InlineData(null, "", 60_000, 50)]
    [InlineData(null, "0283e8" + "0483e8", 60_000, 1000)]
    [InlineData(null, "0283e8" + "0483e8", 100, 100)]
    [InlineData(1000ul, "", 60_000, 1000)]
    [InlineData(1000ul, "0201" + "0401", 60_000, 50)]
    public async Task Streams_of_a_live_track_have_longer_to_arrive(ulong? timeout, string properties, int drainTimeout, int expected)
    {
        MoqtSession session = await StartAsync(
            options: new() { ReorderingTimeout = TimeSpan.FromMilliseconds(50), DrainTimeout = TimeSpan.FromMilliseconds(drainTimeout), Time = _time });
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new() { SubgroupDeliveryTimeout = timeout, ObjectDeliveryTimeout = timeout }, Cancel);
        ITransportStream request = await _server.AcceptStreamAsync(Cancel);
        await SendAsync(request, $"0400{2 + (properties.Length / 2):x2}0700{properties}" + "0b0003" + "020900", endStream: true);
        Subscription subscription = await subscribing;
        await _time.WaitForTimerAsync(TimeSpan.FromMilliseconds(expected));

        _time.Advance(TimeSpan.FromMilliseconds(expected - 1));
        await OpenAsync(Subgroup, endStream: true);
        await Wait.UntilAsync(() => subscription.Unread.Subgroups == 1);
        Assert.False(subscription.IsComplete);

        _time.Advance(TimeSpan.FromMilliseconds(1));
        Assert.Equal(1, await subscription.ReadSubgroupsAsync(Cancel).CountAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel));
    }

    // A live track whose application has stopped reading has its streams refused, so it can't hold up the connection's other tracks.
    // Drafts 18/22/23, section "Request Cancellation and Rejection": a subscriber MAY send STOP_SENDING on a stream it is receiving.
    [Fact]
    public async Task A_live_tracks_streams_are_refused_once_the_application_stops_reading()
    {
        MoqtSession session = await StartAsync(options: new() { UnreadTrackTimeout = TimeSpan.FromSeconds(1), Time = _time });
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new() { SubgroupDeliveryTimeout = 100, ObjectDeliveryTimeout = 100 }, Cancel);
        ITransportStream request = await _server.AcceptStreamAsync(Cancel);
        await SendAsync(request, "04000207000b0003020900", endStream: true);
        Subscription subscription = await subscribing;

        // A group arrives and the application never reads it.
        ITransportStream waiting = await OpenAsync(Subgroup);
        await Wait.UntilAsync(() => subscription.Unread.Subgroups == 1);

        // After the timeout passes with nothing read, the waiting stream is stopped.
        Task refusing = Assert.ThrowsAsync<QuicException>(async () => await WriteForeverAsync(waiting).WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        await Wait.UntilAsync(() =>
        {
            _time.Advance(TimeSpan.FromSeconds(1)); // Again and again, because nothing tells when the idle timer started.
            return refusing.IsCompleted;
        });
        await refusing;
        Assert.False(session.Closed.IsCompleted);
    }

    // After a live track has been refused, reading again takes it up from the next whole group, not a half-delivered older one.
    [Fact]
    public async Task A_refused_live_track_gives_the_next_group_whole_when_the_application_reads_again()
    {
        MoqtSession session = await StartAsync(options: new() { UnreadTrackTimeout = TimeSpan.FromSeconds(1), Time = _time });
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new() { SubgroupDeliveryTimeout = 100, ObjectDeliveryTimeout = 100 }, Cancel);
        await SendAsync(await _server.AcceptStreamAsync(Cancel), "04000207000b0003020900", endStream: true);
        Subscription subscription = await subscribing;

        // A group arrives, the application doesn't read it, and after the timeout it's refused.
        await OpenAsync(SubgroupOf(1));
        await Wait.UntilAsync(() => subscription.Unread.Subgroups == 1);
        await Wait.UntilAsync(() =>
        {
            _time.Advance(TimeSpan.FromSeconds(1));
            return subscription.Unread.Subgroups == 0;
        });

        // The application reads again, so the next group is taken and delivered whole.
        Task<SubgroupReader?> reading = subscription.ReadSubgroupAsync(Cancel).AsTask();
        await OpenAsync(SubgroupOf(2), endStream: true);
        SubgroupReader? next = await reading.WaitAsync(TimeSpan.FromSeconds(30), Cancel);

        Assert.Equal(2ul, next?.Header.GroupId);
        Assert.True(await next!.ReadAsync()); // Its object arrives...
        Assert.False(await next.ReadAsync()); // ...and then the whole group has ended.
    }

    // A reader waiting inside ReadSubgroupAsync is never refused, however long nothing has been read: it gets the group that then arrives, and the ones after it.
    [Fact]
    public async Task A_waiting_reader_gets_a_late_group_and_the_ones_after_it()
    {
        MoqtSession session = await StartAsync(options: new() { UnreadTrackTimeout = TimeSpan.FromMilliseconds(200), Time = _time });
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new() { SubgroupDeliveryTimeout = 50, ObjectDeliveryTimeout = 50 }, Cancel);
        await SendAsync(await _server.AcceptStreamAsync(Cancel), "04000207000b0003020900", endStream: true);
        Subscription subscription = await subscribing;

        // The application is waiting for the next group, with nothing read for longer than the timeout.
        Task<SubgroupReader?> reading = subscription.ReadSubgroupAsync(Cancel).AsTask();
        await Wait.UntilAsync(() => subscription.Unread.Subgroups == 0);
        _time.Advance(TimeSpan.FromMilliseconds(300));

        // A group arrives on a sparse track; the idle check runs, but the waiting reader still gets it.
        await OpenAsync(SubgroupOf(1));
        _time.Advance(TimeSpan.FromMilliseconds(300));
        Assert.Equal(1ul, (await reading.WaitAsync(TimeSpan.FromSeconds(30), Cancel))?.Header.GroupId);

        // And the next sparse group too, so the track wasn't left refused.
        Task<SubgroupReader?> next = subscription.ReadSubgroupAsync(Cancel).AsTask();
        _time.Advance(TimeSpan.FromMilliseconds(300));
        await OpenAsync(SubgroupOf(2));
        _time.Advance(TimeSpan.FromMilliseconds(300));
        Assert.Equal(2ul, (await next.WaitAsync(TimeSpan.FromSeconds(30), Cancel))?.Header.GroupId);
    }

    // A live track's first group gets the whole timeout from when it arrives, not from when the subscription started, so a late first group isn't refused at once.
    [Fact]
    public async Task A_live_tracks_late_first_group_keeps_the_full_time()
    {
        MoqtSession session = await StartAsync(options: new() { UnreadTrackTimeout = TimeSpan.FromSeconds(1), Time = _time });
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new() { SubgroupDeliveryTimeout = 100, ObjectDeliveryTimeout = 100 }, Cancel);
        await SendAsync(await _server.AcceptStreamAsync(Cancel), "04000207000b0003020900", endStream: true);
        Subscription subscription = await subscribing;

        _time.Advance(TimeSpan.FromSeconds(3)); // The first group comes well after subscribing, with nothing read yet.
        await OpenAsync(SubgroupOf(1));
        await Wait.UntilAsync(() => subscription.Unread.Subgroups == 1);
        _time.Advance(TimeSpan.FromMilliseconds(500)); // Less than the timeout, counted from the group's arrival.

        // The group is still there to read, because its time runs from when it arrived.
        SubgroupReader? group = await subscription.ReadSubgroupAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        Assert.Equal(1ul, group?.Header.GroupId);
    }

    // A complete track's streams are kept for their reader however long nobody reads: only a live track is refused.
    [Fact]
    public async Task A_complete_track_is_never_refused_for_being_unread()
    {
        MoqtSession session = await StartAsync(options: new() { UnreadTrackTimeout = TimeSpan.FromSeconds(1), Time = _time });
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel); // No delivery timeout, so the track is complete.
        await SendAsync(await _server.AcceptStreamAsync(Cancel), SubscribeOk);
        Subscription subscription = await subscribing;

        await OpenAsync(Subgroup, endStream: true);
        await Wait.UntilAsync(() => subscription.Unread.Subgroups == 1);
        _time.Advance(TimeSpan.FromSeconds(5)); // Well past the timeout, which only acts on live tracks.

        SubgroupReader? group = await subscription.ReadSubgroupAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel);
        Assert.Equal(3ul, group?.Header.GroupId);
        Assert.True(await group!.ReadAsync()); // The group is still there, whole.
    }

    // Section "Track Alias": "Objects can be sent before the Subscriber knows the Track Alias".
    [Fact]
    public async Task One_stream_giving_up_leaves_the_others_waiting()
    {
        var subscriptions = new SubscriptionTable(_time);
        var subscription = new Subscription(null!, s_track, new(TrackAlias: 7, new(), []), MoqtDraft.Draft22, () => 0, new(), new(256), new());
        ValueTask<Subscription?> first = subscriptions.FindAsync(7, TimeSpan.FromSeconds(0.05));
        ValueTask<Subscription?> second = subscriptions.FindAsync(7, TimeSpan.FromSeconds(5));

        _time.Advance(TimeSpan.FromSeconds(0.05));
        Assert.Null(await first);
        subscriptions.Add(subscription);

        Assert.Same(subscription, await second);
    }

    // What goes on when a request is cancelled can run at once, and use the table from another thread.
    [Fact]
    public async Task Cancelling_requests_doesnt_block_the_table()
    {
        var subscriptions = new SubscriptionTable(TimeProvider.System, hasOnePerTrack: true);
        using var giveUp = new CancellationTokenSource();
        subscriptions.StartRequest(s_track, giveUp);
        bool isFree = false;
        giveUp.Token.Register(() => isFree = Task.Run(() => subscriptions.EndRequest(giveUp)).Wait(TimeSpan.FromSeconds(4)));

        await subscriptions.CancelRequestsAsync(s_track);

        Assert.True(isFree);
    }

    [Theory]
    [InlineData("30" + "08" + "03", false)] // Nobody asked for the alias 8.
    [InlineData("30" + "07" + "03", true)] // Section "Track Alias": subscribers "retain sufficient state to quickly discard these unwanted Objects".
    [InlineData("f0132b3e28" + "0000", false)] // Section "Padding Streams"
    public async Task Streams_that_nobody_wants_are_stopped(string bytes, bool isCancelled)
    {
        (MoqtSession session, Subscription subscription, _) = await SubscribeAsync();
        if (isCancelled)
        {
            subscription.Cancel();
        }

        Task refusing = AssertRefusedAsync(bytes);
        await Wait.UntilAsync(() =>
        {
            _time.Advance(isCancelled ? TimeSpan.Zero : s_reorderingTimeout); // Again and again, because nothing tells when it has started to wait.
            return refusing.IsCompleted;
        });
        await refusing;
        Assert.False(session.Closed.IsCompleted);
    }

    // Section "Track Alias": DUPLICATE_TRACK_ALIAS is 0x5. In draft 22, two subscriptions to one track can share an alias, which this library
    // doesn't support yet. Then only the second one fails.
    [Theory]
    [InlineData("c", false, 0x5ul)]
    [InlineData("b", false, null)]
    [InlineData("c", true, null)]
    public async Task Two_tracks_cant_have_the_same_alias_at_once(string name, bool isOver, ulong? code)
    {
        (MoqtSession session, Subscription subscription, _) = await SubscribeAsync();
        if (isOver)
        {
            subscription.Cancel();
            await subscription.Done;
        }

        Task<Subscription> subscribing = session.RequestTrackAsync(new(["a"], name), new(), Cancel);
        await SendAsync(await _server.AcceptStreamAsync(Cancel), SubscribeOk);

        Exception? error = await Record.ExceptionAsync(() => subscribing);
        Assert.Equal(code, (ulong?)(error as SessionException)?.Error);
        Assert.Equal(name == "b" || code is not null, error is MoqtException);
        Assert.Equal(code is not null, session.Closed.IsCompleted);
        if (name == "b")
        {
            await OpenAsync(Subgroup);
            await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        }
    }

    [Theory]
    [InlineData("30" + "07")] // Ends inside its header.
    [InlineData("30" + "07" + "03" + "00" + "02aa")] // Ends inside an object, which shows when it's read.
    public async Task A_broken_stream_of_objects_closes_the_session(string bytes)
    {
        (MoqtSession session, Subscription subscription, _) = await SubscribeAsync();
        await OpenAsync(bytes, endStream: true);

        if (await subscription.ReadSubgroupsAsync(Cancel).FirstOrDefaultAsync(Cancel) is { } subgroup)
        {
            Assert.True(await subgroup.ReadAsync());
            await Assert.ThrowsAsync<SessionException>(async () => await subgroup.ReadAsync());
        }

        Assert.Equal(0x203ul, Assert.IsType<SessionException>(await session.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    // Section "Malformed Tracks": the subscriber "MUST cancel any corresponding subscription". A track-only property can't be on an object.
    [Theory]
    [InlineData("04c0400000")] // A mandatory track property.
    [InlineData("020e10")] // DEFAULT_PUBLISHER_PRIORITY, which only a track can have.
    public async Task A_malformed_track_is_cancelled(string objectProperties)
    {
        (MoqtSession session, Subscription subscription, ITransportStream request) = await SubscribeAsync();
        ITransportStream other = await OpenAsync(Subgroup);
        await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);
        await OpenAsync("31" + "07" + "03" + "00" + objectProperties + "01aa");
        SubgroupReader subgroup = await subscription.ReadSubgroupsAsync(Cancel).FirstAsync(Cancel);

        await Assert.ThrowsAsync<MalformedTrackException>(async () => await subgroup.ReadAsync());

        Assert.Null(await subscription.Done.WaitAsync(Cancel));
        Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(() => ReadAsync(request))).ErrorCode);
        await Assert.ThrowsAsync<QuicException>(() => WriteForeverAsync(other).WaitAsync(TimeSpan.FromSeconds(4), Cancel));
        Assert.False(session.Closed.IsCompleted);
    }

    // Applications call this, so every error has to come from the task that it returns.
    [Fact]
    public async Task An_error_in_turning_down_an_offer_comes_from_the_task()
    {
        MoqtSession session = await StartAsync();
        await OfferAsync("01" + Track + "07" + "00");
        PublishRequest offer = await session.ReadOffersAsync(Cancel).FirstAsync(Cancel);

        Task rejecting = offer.RejectAsync(RequestError.Redirect);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => rejecting);
    }

    // Draft 18, section "Message Parameters": a subscriber's delivery timeouts can be in PUBLISH_OK. In draft 22 they need a REQUEST_UPDATE.
    // The same goes for FORWARD, section "PUBLISH": a publisher can offer a track "until the subscriber resumes it".
    [Theory]
    [InlineData(18, "00", false, "070001" + "00")]
    [InlineData(18, "00", true, "070007" + "02" + "0281f4" + "0481f4")]
    [InlineData(18, "011000", false, "070001" + "00")]
    [InlineData(22, "00", false, "070001" + "00")]
    [InlineData(22, "00", true, "070001" + "00" + "020008" + "00" + "02" + "0281f4" + "0481f4")]
    [InlineData(22, "011000", false, "070001" + "00" + "020004" + "00" + "01" + "1001")]
    [InlineData(22, "011000", true, "070001" + "00" + "02000a" + "00" + "03" + "0281f4" + "0481f4" + "0a01")]
    public async Task An_application_gets_an_offered_track_the_way_it_wants(int draft, string parameters, bool isLive, string expected)
    {
        (_client, _server) = InMemoryConnection.CreatePair(draft);
        MoqtSession session = await StartAsync();
        ITransportStream request = await OfferAsync("01" + Track + "07" + parameters);
        PublishRequest offer = await session.ReadOffersAsync(Cancel).FirstAsync(Cancel);

        await using SubscribedTrack track = await offer.AcceptAsync(isLive ? Delivery.Live(TimeSpan.FromMilliseconds(500)) : null); // Without waiting for an answer.

        Assert.Equal((s_track, s_track), (offer.Track, track.Name));
        Assert.Equal(isLive, track.Subscription.Timeouts.IsLive);
        string sent = "";
        while (sent.Length < expected.Length)
        {
            sent += await ReadHexAsync(request);
        }

        Assert.Equal(expected, sent);
        await Assert.ThrowsAsync<InvalidOperationException>(() => offer.AcceptAsync());
        await Assert.ThrowsAsync<InvalidOperationException>(() => offer.RejectAsync());
    }

    // Section "Updating Subscriptions": a publisher that refuses a change has to end the subscription. The loop mustn't wait for ever if it doesn't.
    [Fact]
    public async Task An_offered_track_ends_if_the_publisher_refuses_how_its_wanted()
    {
        MoqtSession session = await StartAsync();
        ITransportStream request = await OfferAsync("01" + Track + "07" + "011000");
        await using SubscribedTrack track = await (await session.ReadOffersAsync(Cancel).FirstAsync(Cancel)).AcceptAsync();

        await SendAsync(request, "050005" + "0000" + "026e6f");

        await Assert.ThrowsAnyAsync<MoqtException>(() => track.CountAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(5), Cancel));
    }

    // Section "PUBLISH": the answer to "a PUBLISH for a Track it does not wish to receive" is UNINTERESTED, which is 0x20.
    [Fact]
    public async Task Offers_are_turned_down_for_an_application_that_doesnt_read_them()
    {
        Task<MoqtSession> starting = MoqtSession.StartAsync(_client, isServer: false, new(), Cancel, options: new());
        await _server.AcceptStreamAsync(Cancel);
        await OpenAsync(Setup);
        MoqtSession session = await starting;

        ITransportStream request = await OfferAsync("01" + Track + "07" + "00");

        Assert.StartsWith("20", (await ReadHexAsync(request))[6..]);
        Assert.Throws<InvalidOperationException>(() => session.ReadOffersAsync(Cancel));
    }

    // "Data that waits for too long is skipped": here on the subscriber's side, whose application is slow. The publisher has no timeouts of its own.
    [Theory]
    [InlineData(300)]
    [InlineData(null)]
    public async Task Only_a_live_track_skips_groups_that_nobody_reads(int? timeout)
    {
        Subscription subscription = await SubscribeAsync(timeout);
        ITransportStream first = await OpenAsync(SubgroupOf(1));
        await OpenAsync(SubgroupOf(2));
        await Wait.UntilAsync(() => subscription.Unread.Subgroups == 2);
        _time.Advance(TimeSpan.FromMilliseconds(301));
        await OpenAsync(SubgroupOf(3)); // The first two have waited for too long by now.
        await Wait.UntilAsync(() => subscription.Unread.Subgroups == (timeout is null ? 3 : 1));

        Assert.Equal(timeout is null ? 1ul : 3ul, (await subscription.ReadSubgroupAsync(Cancel))?.Header.GroupId);
        Assert.Equal(timeout is not null, first.WritingEnded.IsCompleted); // Its stream makes room for others.
    }

    [Theory]
    [InlineData(300)]
    [InlineData(null)]
    public async Task Only_a_live_track_starts_with_the_newest_group_after_a_break(int? timeout)
    {
        Subscription subscription = await SubscribeAsync(timeout);
        ITransportStream first = await OpenAsync(SubgroupOf(1));
        await OpenAsync(SubgroupOf(2));
        await Wait.UntilAsync(() => subscription.Unread.Subgroups == 2);
        _time.Advance(TimeSpan.FromMilliseconds(301));

        Assert.Equal(timeout is null ? 1ul : 2ul, (await subscription.ReadSubgroupAsync(Cancel))?.Header.GroupId);
        Assert.Equal(timeout is not null, first.WritingEnded.IsCompleted);
    }

    [Theory]
    [InlineData(300)]
    [InlineData(null)]
    public async Task Only_a_live_track_goes_on_when_a_newer_group_has_waited_for_too_long(int? timeout)
    {
        Subscription subscription = await SubscribeAsync(timeout);
        await OpenAsync(SubgroupOf(5));
        SubgroupReader group = (await subscription.ReadSubgroupAsync(Cancel))!;
        Assert.True(await group.ReadAsync());
        Task<bool> next = group.ReadAsync().AsTask();
        _time.Advance(TimeSpan.FromSeconds(1));
        await OpenAsync(SubgroupOf(4)); // It isn't newer.
        await Wait.UntilAsync(() => subscription.Unread.Subgroups == 1);
        _time.Advance(TimeSpan.FromSeconds(1));
        Assert.False(next.IsCompleted);

        await OpenAsync(SubgroupOf(6));
        await (timeout is null ? Wait.UntilAsync(() => subscription.Unread.Subgroups == 2) : _time.WaitForTimerAsync(TimeSpan.FromMilliseconds(301)));
        _time.Advance(TimeSpan.FromMilliseconds(300));
        Assert.False(next.IsCompleted);
        _time.Advance(TimeSpan.FromMilliseconds(1));
        if (timeout is not null)
        {
            await Assert.ThrowsAsync<QuicException>(() => next.WaitAsync(TimeSpan.FromSeconds(30), Cancel));
        }

        Assert.Equal(timeout is not null, next.IsCompleted);
    }

    // Streams can arrive in another order than they were opened in, for example when a packet is lost. The timeout makes the track live.
    [Theory]
    [InlineData(null, false, new[] { 3, 4 })]
    [InlineData(null, true, new[] { 4, 3 })]
    [InlineData(60_000, false, new[] { 4, 3 })]
    public async Task Only_a_complete_track_waits_a_while_for_an_earlier_stream(int? timeout, bool isTooLate, int[] groups)
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new() { ObjectDeliveryTimeout = (ulong?)timeout }, Cancel);
        await SendAsync(await _server.AcceptStreamAsync(Cancel), SubscribeOk);
        Subscription subscription = await subscribing;

        ITransportStream earlier = await OpenAsync(Subgroup[..4]);
        var later = (InMemoryStream)await OpenAsync("30" + "07" + "04" + "00");
        await Wait.UntilAsync(() => later.Unread == 0);
        Assert.Equal(0, timeout is null ? subscription.Unread.Subgroups : 0);
        if (isTooLate)
        {
            _time.Advance(s_reorderingTimeout);
        }

        await Wait.UntilAsync(() => subscription.Unread.Subgroups == (groups[0] == 4 ? 1 : 0));
        await SendAsync(earlier, Subgroup[4..]);

        Assert.Equal(groups, await subscription.ReadSubgroupsAsync(Cancel).Take(2).Select(group => (int)group.Header.GroupId).ToArrayAsync(Cancel));
    }

    [Fact]
    public async Task A_stream_that_stops_in_its_header_holds_up_a_track_only_once()
    {
        (MoqtSession _, Subscription subscription, _) = await SubscribeAsync();
        await OpenAsync(Subgroup[..4]);
        await OpenAsync(Subgroup);
        Assert.Equal(0, subscription.Unread.Subgroups);
        await _time.WaitForTimerAsync(s_reorderingTimeout); // Of the first of them, because they're accepted one after another.

        _time.Advance(s_reorderingTimeout);
        await OpenAsync(Subgroup);

        Assert.Equal(2, await subscription.ReadSubgroupsAsync(Cancel).Take(2).CountAsync(Cancel).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Cancel));
    }

    private static string SubgroupOf(int group) => $"3007{group:x2}0001aa";

    private static async Task WriteForeverAsync(ITransportStream stream)
    {
        while (true)
        {
            await stream.WriteAsync(new byte[10_000], endStream: false);
        }
    }

    // Section "Session Termination Codes": draft 23 closes with the exact code, where 18 and 22 only have PROTOCOL_VIOLATION (0x3) for it.
    // The cases are from the interop run: a REQUEST_UPDATE with PAUSED = 2, and one with a GROUP_ORDER that isn't allowed, both INVALID_PARAMETER (0x305).
    [Theory]
    [InlineData(22, true, 0x3)]
    [InlineData(23, true, 0x305)]
    [InlineData(22, false, 0x3)]
    [InlineData(23, false, 0x305)]
    public async Task A_bad_request_update_closes_with_the_drafts_code(int number, bool isPause, ulong wire)
    {
        MoqtDraft draft = Drafts.Get(number);
        (_client, _server) = InMemoryConnection.CreatePair(number);
        MoqtSession session = await StartPublisherAsync(draft);
        ITransportStream request = await _server.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);
        await request.WriteAsync(Build(draft, writer => new SubscribeMessage(0, s_track, new()).Write(writer, draft)), endStream: false);
        await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new PublishedTrack(s_track));

        await request.WriteAsync(
            Build(draft, writer =>
            {
                writer.Begin(RequestUpdateMessage.Type);
                writer.WriteNumber(0); // The request's id.
                writer.WriteNumber(1); // One parameter.
                writer.WriteKey(isPause ? (ulong)draft.PauseParameter : (ulong)ParameterType.GroupOrder);
                writer.WriteNumber(isPause ? 2u : 1u); // PAUSED must be 0 or 1; GROUP_ORDER can't be in a subscription update at all.
                writer.End();
            }),
            endStream: false);

        Assert.Equal(wire, (await _server.Closed.WaitAsync(TimeSpan.FromSeconds(4), Cancel)).ErrorCode);
    }

    private async Task<MoqtSession> StartPublisherAsync(MoqtDraft draft)
    {
        ITransportStream control = await _server.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        await control.WriteAsync(Build(draft, writer => { writer.Begin(SetupMessage.Type); writer.End(); }), endStream: false);
        Task<MoqtSession> starting = MoqtSession.StartAsync(_client, isServer: true, new(), Cancel, new() { AcceptsOffers = true, DrainTimeout = s_drainTimeout, Time = _time });
        await _server.AcceptStreamAsync(Cancel);
        return await starting;
    }

    private static byte[] Build(MoqtDraft draft, Action<MessageWriter> write)
    {
        var writer = new MessageWriter(draft);
        write(writer);
        return writer.Written.ToArray();
    }

    private static async Task SendAsync(ITransportStream stream, string bytes, bool endStream = false) =>
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream);

    private static async Task StopReadingAsync(ITransportStream stream)
    {
        stream.StopReading(0x1);
        await Assert.ThrowsAsync<QuicException>(() => ReadAsync(stream)); // By then the other side knows.
    }

    private async Task<ITransportStream> OfferNextAsync(ulong i)
    {
        ITransportStream stream = await _server.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);
        var writer = new MessageWriter();
        new PublishMessage(RequestId: 1 + (2 * i), s_track, TrackAlias: i, new(), Properties: []).Write(writer, MoqtDraft.Draft22);
        await writer.SendAsync(stream, endStream: true);
        return stream;
    }

    private static async Task<string> ReadHexAsync(ITransportStream stream)
    {
        byte[] bytes = new byte[2000];
        return Convert.ToHexStringLower(bytes.AsSpan(0, await stream.ReadAsync(bytes)));
    }

    private static async Task<int> ReadAsync(ITransportStream stream) => await stream.ReadAsync(new byte[1]);

    private async Task<MoqtSession> StartAsync(bool isServer = false, MoqtOptions? options = null)
    {
        await OpenAsync(Setup); // First, so that the session doesn't wait for it, which would start a timer.
        options ??= new() { AcceptsOffers = true, DrainTimeout = s_drainTimeout, Time = _time };
        Task<MoqtSession> starting = MoqtSession.StartAsync(_client, isServer, new(), Cancel, options);
        await _server.AcceptStreamAsync(Cancel);
        return await starting;
    }

    private async Task<(MoqtSession Session, Subscription Subscription, ITransportStream Request)> SubscribeAsync(MoqtOptions? options = null)
    {
        MoqtSession session = await StartAsync(options: options);
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new(), Cancel);
        ITransportStream request = await AcceptRequestAsync(Subscribe);
        await SendAsync(request, SubscribeOk);
        return (session, await subscribing, request);
    }

    private async Task<Subscription> SubscribeAsync(int? timeout)
    {
        MoqtSession session = await StartAsync();
        Task<Subscription> subscribing = session.RequestTrackAsync(s_track, new() { ObjectDeliveryTimeout = (ulong?)timeout }, Cancel);
        await SendAsync(await _server.AcceptStreamAsync(Cancel), SubscribeOk);
        return await subscribing;
    }

    private Task<ITransportStream> OfferAsync(string body) => OpenAsync($"1d{body.Length / 2:x4}{body}", bidirectional: true);

    private async Task<ITransportStream> OpenAsync(string bytes, bool endStream = false, bool bidirectional = false)
    {
        ITransportStream stream = await _server.OpenStreamAsync(bidirectional, priority: 0, Cancel);
        await SendAsync(stream, bytes, endStream);
        return stream;
    }

    /// <summary>The other side can refuse a stream while its first bytes are still being written, or at any later write.</summary>
    private async Task AssertRefusedAsync(string bytes) =>
        await Assert.ThrowsAsync<QuicException>(async () => await WriteForeverAsync(await OpenAsync(bytes)).WaitAsync(TimeSpan.FromSeconds(4), Cancel));

    private async Task<ITransportStream> AcceptRequestAsync(string expected)
    {
        ITransportStream request = await _server.AcceptStreamAsync(Cancel);
        byte[] bytes = new byte[expected.Length / 2];
        Assert.Equal(bytes.Length, await request.ReadAsync(bytes));
        Assert.Equal(expected, Convert.ToHexStringLower(bytes));
        return request;
    }
}
