using System.Net;
using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public sealed class QuicStreamTests : IAsyncLifetime
{
    private static readonly MoqtDraft[] s_drafts = [MoqtDraft.Draft22];

    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();
    private QuicListener _listener = null!;
    private QuicConnection _client = null!;
    private QuicConnection _server = null!;

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());
        _listener = new(new IPEndPoint(IPAddress.IPv6Any, 0), s_drafts, _certificate);
        _client = await QuicConnection.ConnectAsync("localhost", _listener.Port, s_drafts, _trustedFile, Cancel);
        _server = await _listener.AcceptAsync(Cancel);
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
        await _server.DisposeAsync();
        await _listener.DisposeAsync();
        _certificate.Dispose();
        File.Delete(_trustedFile);
    }

    // Drafts 18 and 22, section "Session initialization": control and object streams are one-way, requests two-way.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_stream_reaches_the_other_side_with_its_kind(bool bidirectional)
    {
        QuicStream opened = await _client.OpenStreamAsync(bidirectional, Cancel);
        QuicStream accepted = await _server.AcceptStreamAsync(Cancel);

        Assert.Equal(bidirectional, opened.IsBidirectional);
        Assert.Equal(bidirectional, accepted.IsBidirectional);
    }

    [Fact]
    public async Task Either_side_can_open_streams()
    {
        await _server.OpenStreamAsync(bidirectional: false, Cancel);

        Assert.False((await _client.AcceptStreamAsync(Cancel)).IsBidirectional);
    }

    [Fact]
    public async Task Opening_a_stream_waits_for_room()
    {
        QuicStream first = await _client.OpenStreamAsync(bidirectional: false, Cancel);
        for (int i = 1; i < QuicConfiguration.MaxPeerStreams; i++)
        {
            await _client.OpenStreamAsync(bidirectional: false, Cancel);
        }

        using var cancelled = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _client.OpenStreamAsync(bidirectional: false, cancelled.Token));
        await _client.OpenStreamAsync(bidirectional: true, Cancel);

        // The cancelled stream doesn't take the place that the first one leaves.
        first.Abort();
        await _client.OpenStreamAsync(bidirectional: false, Cancel).WaitAsync(TimeSpan.FromSeconds(5), Cancel);

        Task<QuicStream> waiting = _client.OpenStreamAsync(bidirectional: false, Cancel);
        await _server.CloseAsync(0x3);
        Assert.Equal(0x3ul, (await Assert.ThrowsAsync<QuicException>(() => waiting)).ErrorCode);
    }

    [Fact]
    public async Task Opening_a_stream_never_hangs_while_the_connection_closes()
    {
        async Task OpenUntilClosedAsync()
        {
            while (true)
            {
                await _client.OpenStreamAsync(bidirectional: false, Cancel).WaitAsync(TimeSpan.FromSeconds(5), Cancel);
            }
        }

        Task[] opening = [.. Enumerable.Range(0, 8).Select(_ => Assert.ThrowsAsync<QuicException>(OpenUntilClosedAsync))];
        await _client.CloseAsync(errorCode: 0);

        await Task.WhenAll(opening);
    }

    [Fact]
    public async Task Streams_end_with_their_connection()
    {
        Task<QuicStream> accepting = _client.AcceptStreamAsync(Cancel);

        await _server.CloseAsync(0x3);

        Assert.Equal(0x3ul, (await Assert.ThrowsAsync<QuicException>(() => accepting)).ErrorCode);
        Assert.Equal(0x3ul, (await Assert.ThrowsAsync<QuicException>(() => _client.OpenStreamAsync(bidirectional: true, Cancel))).ErrorCode);
    }
}
