using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging;
using MoQT.NET.Relay;
using MoQT.NET.Tests.Quic;

namespace MoQT.NET.Tests.Relay;

public sealed class RelayOverQuicTests : IAsyncDisposable
{
    private const int GroupCount = 10;
    private const int GroupLength = 30;
    private const int FrameSize = 50_000;

    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();
    private readonly MoqtListener _listener;
    private readonly TestLog _log = new(wanted: "Session");
    private readonly Task _serving;

    public RelayOverQuicTests()
    {
        File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());
        _listener = new(port: 0, _certificate, new() { IsForRelay = true });
        _serving = ServeAsync(new(new TokenRules(), new LoggerFactory([_log]).CreateLogger<MoqtRelay>(), new() { LogAddresses = true }));
    }

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    public async ValueTask DisposeAsync()
    {
        await _listener.DisposeAsync();
        await _serving;
        _log.Dispose();
        _certificate.Dispose();
        File.Delete(_trustedFile);
    }

    // One client uses plain QUIC and the other one WebTransport, each with another draft.
    [Theory]
    [InlineData("moqt", 18, "https", 23)]
    [InlineData("https", 22, "moqt", 18)]
    public async Task Video_goes_from_one_client_to_the_other(string publisherScheme, int publisherDraft, string subscriberScheme, int subscriberDraft)
    {
        await using MoqtSession publisher = await ConnectAsync(publisherScheme, publisherDraft, token: "in"), subscriber = await ConnectAsync(subscriberScheme, subscriberDraft, token: "in");
        var track = new PublishedTrack(new(["room"], "video"));
        await publisher.PublishAsync(track, Cancel);
        await using SubscribedTrack subscribed = await subscriber.SubscribeAsync(track.Name, cancellationToken: Cancel);

        Task writing = WriteAsync(track, _ => Task.CompletedTask); // While the other one reads, because it would be cut off if it took nothing for a while.

        Assert.Equal(GroupCount, await CountGroupsAsync(subscribed));
        await writing;
    }

    // The relay has to ask the publisher for the beginning of the first group, and has kept the beginning of a later one itself.
    [Theory]
    [InlineData("moqt", 18, true, "https", 23)]
    [InlineData("https", 18, false, "moqt", 22)]
    [InlineData("https", 22, true, "moqt", 18)]
    [InlineData("moqt", 23, false, "https", 22)]
    [InlineData("moqt", 23, true, "moqt", 23)]
    public async Task Clients_can_join_in_the_middle_of_a_group(string publisherScheme, int publisherDraft, bool isOffered, string subscriberScheme, int subscriberDraft)
    {
        const int Middle = GroupLength / 2;
        const int LaterGroup = 6;
        await using MoqtSession publisher = await ConnectAsync(publisherScheme, publisherDraft, token: "in"),
            first = await ConnectAsync(subscriberScheme, subscriberDraft, token: "in"), second = await ConnectAsync(subscriberScheme, subscriberDraft, token: "in");
        var track = new PublishedTrack(new(["room"], "video")) { MaxNewestGroupSize = GroupLength * FrameSize };
        int firstCount = 0, secondCount = 0;
        Task<int> firstReading = null!, secondReading = null!;

        await WriteAsync(track, async written =>
        {
            if (written == Middle)
            {
                await StartAsync();
                await Wait.UntilAsync(() => firstCount > 0); // Otherwise, the next group can start before the older objects of this one have come.
            }
            else if (written == (LaterGroup * GroupLength) + Middle)
            {
                await Wait.UntilAsync(() => firstCount == written); // Now the relay has this half.
                secondReading = CountGroupsAsync(await JoinAsync(second), count => secondCount = count);
                await Wait.UntilAsync(() => secondCount > 0);
            }
        });

        Assert.Equal((GroupCount, GroupCount - LaterGroup), (await firstReading, await secondReading));

        async Task StartAsync()
        {
            await (isOffered ? publisher.PublishAsync(track, Cancel) : publisher.AnnounceAsync(["room"], Cancel));
            Task<SubscribedTrack> joining = JoinAsync(first);
            if (!isOffered)
            {
                await (await publisher.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(track);
            }

            firstReading = CountGroupsAsync(await joining, count => firstCount = count);
        }

        Task<SubscribedTrack> JoinAsync(MoqtSession subscriber) => subscriber.SubscribeAsync(track.Name, TrackStart.CurrentGroup, cancellationToken: Cancel);
    }

    // What the publisher writes while it's away comes from its newest group, once it's back.
    [Theory]
    [InlineData("moqt", 18, true, "https", 23)]
    [InlineData("https", 22, false, "moqt", 18)]
    [InlineData("https", 23, true, "moqt", 22)]
    [InlineData("moqt", 23, false, "moqt", 23)]
    public async Task Subscribers_miss_nothing_if_a_publisher_is_cut_off_and_comes_back(string publisherScheme, int publisherDraft, bool isOffered, string subscriberScheme, int subscriberDraft)
    {
        const int Cut = (3 * GroupLength) + 10;
        const int Back = Cut + 5;
        using var wire = new TestWire(_listener.Port);
        await using MoqtSession publisher = await ConnectAsync(publisherScheme, publisherDraft, token: "in", wire), subscriber = await ConnectAsync(subscriberScheme, subscriberDraft, token: "in");
        MoqtSession? back = null;
        var track = new PublishedTrack(new(["room"], "video")) { MaxNewestGroupSize = 2 * GroupLength * FrameSize };
        Task answering = await PublishAsync(publisher);
        await using SubscribedTrack subscribed = await subscriber.SubscribeAsync(track.Name, cancellationToken: Cancel);
        await answering;
        int count = 0;
        Task<int> reading = CountGroupsAsync(subscribed, read => count = read);

        await WriteAsync(track, async written =>
        {
            if (written == Cut)
            {
                await Wait.UntilAsync(() => count == written);
                wire.Cut();
            }
            else if (written == Back)
            {
                await _log.Lines.ReadAllAsync(Cancel).FirstAsync(line => line.Text.Contains("was lost", StringComparison.Ordinal), Cancel);
                back = await ConnectAsync(publisherScheme, publisherDraft, token: "in");
                await await PublishAsync(back);
                await Wait.UntilAsync(() => count == written); // The track only has them until the next group starts.
            }
        });

        Assert.Equal(GroupCount, await reading);
        await back!.DisposeAsync();

        // The result completes once the relay has asked for the track, if it has to.
        async Task<Task> PublishAsync(MoqtSession session)
        {
            await (isOffered ? session.PublishAsync(track, Cancel) : session.AnnounceAsync(["room"], Cancel));
            return isOffered ? Task.CompletedTask : AnswerAsync(session);
        }

        async Task AnswerAsync(MoqtSession session) => await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(track);
    }

    [Theory]
    [InlineData("moqt", 18, "https", 23)]
    [InlineData("https", 22, "moqt", 23)]
    public async Task Subscribers_miss_nothing_if_one_of_two_publishers_leaves(string leavingScheme, int leavingDraft, string stayingScheme, int stayingDraft)
    {
        const int Last = (3 * GroupLength) + 10;
        await using MoqtSession leaving = await ConnectAsync(leavingScheme, leavingDraft, token: "in"), staying = await ConnectAsync(stayingScheme, stayingDraft, token: "in"),
            subscriber = await ConnectAsync("moqt", 22, token: "in");
        var track = new PublishedTrack(new(["room"], "video"));
        await leaving.PublishAsync(track, Cancel);
        await staying.PublishAsync(track, Cancel);
        await using SubscribedTrack subscribed = await subscriber.SubscribeAsync(track.Name, cancellationToken: Cancel);
        Task<int> reading = CountGroupsAsync(subscribed);

        await WriteAsync(track, written => written == Last ? leaving.DisposeAsync().AsTask() : Task.CompletedTask);

        Assert.Equal(GroupCount, await reading);
    }

    [Fact]
    public async Task A_client_with_the_wrong_token_is_turned_away()
    {
        MoqtException refused = await Assert.ThrowsAnyAsync<MoqtException>(async () =>
        {
            await using MoqtSession session = await ConnectAsync("moqt", 23, token: "wrong");
            throw await session.Closed.WaitAsync(Cancel);
        }); // It can come before the client has started.

        Assert.Equal(0x2ul, refused.ErrorCode); // Section "Session Termination Error Codes": UNAUTHORIZED.
    }

    [Theory]
    [InlineData("moqt")]
    [InlineData("https")]
    public async Task Logs_have_the_address_of_a_client_if_you_want(string scheme)
    {
        await using MoqtSession session = await ConnectAsync(scheme, 23, token: "in");

        Assert.Matches(@"^Session 1 comes from (127\.0\.0\.1|::1)\.", (await _log.Lines.ReadAsync(Cancel)).Text);
    }

    /// <summary>Writes the whole track, and calls something before each object, with how many there have been.</summary>
    private static async Task WriteAsync(PublishedTrack track, Func<int, Task> onNext)
    {
        byte[] frame = new byte[FrameSize];
        for (int i = 0; i < GroupCount; i++)
        {
            await using GroupWriter group = track.StartGroup();
            for (byte id = 0; id < GroupLength; id++)
            {
                await onNext((i * GroupLength) + id);
                frame.AsSpan().Fill(id);
                await group.WriteAsync(frame, Cancel);
            }
        }

        await track.DisposeAsync();
    }

    /// <summary>Reads a track to its end, and checks that every group is whole.</summary>
    private static async Task<int> CountGroupsAsync(SubscribedTrack track, Action<int>? onObject = null)
    {
        int count = 0;
        await foreach (MoqtObject item in track)
        {
            Assert.Equal((ulong)(count++ % GroupLength), item.Id);
            Assert.Equal(FrameSize, item.Payload.Length);
            Assert.False(item.Payload.Span.ContainsAnyExcept((byte)item.Id));
            onObject?.Invoke(count);
        }

        Assert.Equal(0, count % GroupLength);
        return count / GroupLength;
    }

    private async Task ServeAsync(MoqtRelay relay)
    {
        List<Task> sessions = [];
        await foreach (MoqtSession session in _listener)
        {
            sessions.Add(relay.ServeAsync(session, Cancel));
        }

        await Task.WhenAll(sessions);
    }

    private async Task<MoqtSession> ConnectAsync(string scheme, int draft, string token, TestWire? wire = null)
    {
        var options = new MoqtOptions
        {
            TrustedCertificateFile = _trustedFile,
            Drafts = [Drafts.Get(draft)],
            IdleTimeout = TimeSpan.FromSeconds(wire is null ? 30 : 3), // So that the relay soon notices if it's cut.
            KeepAliveInterval = TimeSpan.FromSeconds(0.5),
        };
        return await MoqtSession.ConnectAsync(new($"{scheme}://localhost:{wire?.Port ?? _listener.Port}/?token={token}"), options, Cancel);
    }

    private sealed class TokenRules : RelayRules
    {
        public override Task<RelayPass?> AdmitAsync(RelayVisitor visitor, CancellationToken cancellationToken) =>
            Task.FromResult(visitor.RequestedAddress?.Query == "?token=in" ? new RelayPass("all") { Publish = [[]], Subscribe = [[]] } : null);
    }
}
