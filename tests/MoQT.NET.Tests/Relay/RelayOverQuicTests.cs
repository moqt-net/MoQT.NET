using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging;
using MoQT.NET.Relay;
using MoQT.NET.Tests.Quic;

namespace MoQT.NET.Tests.Relay;

public sealed class RelayOverQuicTests : IAsyncDisposable
{
    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();
    private readonly MoqtListener _listener;
    private readonly TestLog _log = new(wanted: "comes from");
    private readonly Task _serving;

    public RelayOverQuicTests()
    {
        File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());
        _listener = new(port: 0, _certificate, new() { AcceptsOffers = true });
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

        Task writing = WriteAsync(); // While the other one reads, because it would be cut off if it took nothing for a while.
        int count = 0;
        await foreach (MoqtObject item in subscribed)
        {
            Assert.Equal((ulong)(count++ % 30), item.Id);
            Assert.Equal(50_000, item.Payload.Length);
            Assert.False(item.Payload.Span.ContainsAnyExcept((byte)item.Id));
        }

        Assert.Equal(300, count);
        await writing;

        async Task WriteAsync()
        {
            byte[] frame = new byte[50_000];
            for (int i = 0; i < 10; i++)
            {
                await using GroupWriter group = track.StartGroup();
                for (byte id = 0; id < 30; id++)
                {
                    frame.AsSpan().Fill(id);
                    await group.WriteAsync(frame, Cancel);
                }
            }

            await track.DisposeAsync();
        }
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

    private async Task ServeAsync(MoqtRelay relay)
    {
        List<Task> sessions = [];
        await foreach (MoqtSession session in _listener)
        {
            sessions.Add(relay.ServeAsync(session, Cancel));
        }

        await Task.WhenAll(sessions);
    }

    private Task<MoqtSession> ConnectAsync(string scheme, int draft, string token) =>
        MoqtSession.ConnectAsync(new($"{scheme}://localhost:{_listener.Port}/?token={token}"), new() { TrustedCertificateFile = _trustedFile, Drafts = [Drafts.Get(draft)] }, Cancel);

    private sealed class TokenRules : RelayRules
    {
        public override Task<RelayPass?> AdmitAsync(RelayVisitor visitor, CancellationToken cancellationToken) =>
            Task.FromResult(visitor.RequestedAddress?.Query == "?token=in" ? new RelayPass("all") { Publish = [[]], Subscribe = [[]] } : null);
    }
}
