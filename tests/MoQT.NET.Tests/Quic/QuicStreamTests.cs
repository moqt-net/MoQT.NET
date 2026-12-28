using System.Collections.Concurrent;
using System.Net;
using System.Security.Cryptography;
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
        await opened.WriteAsync(new byte[1], endStream: false);
        QuicStream accepted = await _server.AcceptStreamAsync(Cancel);

        Assert.Equal(bidirectional, opened.IsBidirectional);
        Assert.Equal(bidirectional, accepted.IsBidirectional);
    }

    [Fact]
    public async Task Either_side_can_open_streams()
    {
        QuicStream opened = await _server.OpenStreamAsync(bidirectional: false, Cancel);
        await opened.WriteAsync(new byte[1], endStream: false);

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
    public async Task A_one_way_stream_carries_bytes_to_its_end()
    {
        QuicStream sender = await _client.OpenStreamAsync(bidirectional: false, Cancel);
        await sender.WriteAsync("moqt"u8.ToArray(), endStream: false);
        QuicStream receiver = await _server.AcceptStreamAsync(Cancel);
        await sender.WriteAsync("22"u8.ToArray(), endStream: false);
        await sender.WriteAsync(default, endStream: true);

        Assert.Equal("moqt22"u8.ToArray(), await ReadToEndAsync(receiver, bufferSize: 3));
        await Assert.ThrowsAsync<QuicException>(async () => await sender.WriteAsync(new byte[1], endStream: false));
    }

    [Fact]
    public async Task Both_sides_can_send_on_a_two_way_stream()
    {
        QuicStream client = await _client.OpenStreamAsync(bidirectional: true, Cancel);
        await client.WriteAsync("ask"u8.ToArray(), endStream: true);
        QuicStream server = await _server.AcceptStreamAsync(Cancel);
        await server.WriteAsync("answer"u8.ToArray(), endStream: true);

        Assert.Equal("ask"u8.ToArray(), await ReadToEndAsync(server, bufferSize: 16));
        Assert.Equal("answer"u8.ToArray(), await ReadToEndAsync(client, bufferSize: 16));
    }

    [Fact]
    public async Task A_slow_reader_holds_the_writer_back()
    {
        byte[] sent = RandomNumberGenerator.GetBytes(2_000_000);
        QuicStream sender = await _client.OpenStreamAsync(bidirectional: false, Cancel);
        await sender.WriteAsync(sent.AsMemory(..1_000_000), endStream: false); // MsQuic copies one large write.
        Task writing = sender.WriteAsync(sent.AsMemory(1_000_000..), endStream: true).AsTask();
        QuicStream receiver = await _server.AcceptStreamAsync(Cancel);

        await Assert.ThrowsAsync<TimeoutException>(() => writing.WaitAsync(TimeSpan.FromMilliseconds(200), Cancel));

        Assert.Equal(sent, await ReadToEndAsync(receiver, bufferSize: 5000));
        await writing;
    }

    [Fact]
    public async Task A_second_read_has_to_wait_for_the_first()
    {
        QuicStream stream = await _client.OpenStreamAsync(bidirectional: true, Cancel);
        ValueTask<int> first = stream.ReadAsync(new byte[1]);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await stream.ReadAsync(new byte[1]));

        await _client.CloseAsync(errorCode: 0);
        await Assert.ThrowsAsync<QuicException>(async () => await first);
    }

    [Fact]
    public async Task Reading_needs_room_for_a_byte()
    {
        QuicStream stream = await _client.OpenStreamAsync(bidirectional: true, Cancel);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await stream.ReadAsync(Memory<byte>.Empty).AsTask().WaitAsync(TimeSpan.FromSeconds(5), Cancel));
    }

    // Drafts 18 and 22, section "Priorities": more important data is sent first when not everything fits.
    [Fact]
    public async Task A_stream_with_a_higher_priority_overtakes_the_others()
    {
        const byte Important = 1;
        List<QuicStream> streams = [];
        for (int i = 0; i < 50; i++)
        {
            streams.Add(await _client.OpenStreamAsync(bidirectional: false, Cancel, priority: 0));
        }

        streams.Add(await _client.OpenStreamAsync(bidirectional: false, Cancel, priority: ushort.MaxValue));
        byte[] bytes = new byte[60_000];
        byte[] important = [.. Enumerable.Repeat(Important, bytes.Length)];
        Task[] writing = [.. streams.Select(stream => stream.WriteAsync(stream == streams[^1] ? important : bytes, endStream: true).AsTask())];

        var arrived = new ConcurrentQueue<byte>();
        await Task.WhenAll(writing.Select(async _ =>
        {
            QuicStream stream = await _server.AcceptStreamAsync(Cancel);
            arrived.Enqueue((await ReadToEndAsync(stream, bufferSize: 60_000))[0]);
        }));
        await Task.WhenAll(writing);

        Assert.Contains(Important, arrived.Take(40));
    }

    // Drafts 18 and 22, section "Stream Reset Error Codes": 0x1 is CANCELLED.
    [Fact]
    public async Task Resetting_tells_the_reader_why()
    {
        QuicStream sender = await _client.OpenStreamAsync(bidirectional: true, Cancel);
        await sender.WriteAsync(new byte[1], endStream: false);
        QuicStream receiver = await _server.AcceptStreamAsync(Cancel);
        Assert.Equal(1, await receiver.ReadAsync(new byte[1]));
        ValueTask<int> reading = receiver.ReadAsync(new byte[1]);

        sender.Reset(0x1);

        Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(async () => await reading)).ErrorCode);
        Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(async () => await receiver.ReadAsync(new byte[1]))).ErrorCode);
        await Assert.ThrowsAsync<QuicException>(async () => await sender.WriteAsync(new byte[1], endStream: false));

        // The other direction goes on.
        await receiver.WriteAsync(new byte[1], endStream: true);
        Assert.Single(await ReadToEndAsync(sender, bufferSize: 16));
    }

    [Fact]
    public async Task Stopping_reading_tells_the_writer_why()
    {
        QuicStream sender = await _client.OpenStreamAsync(bidirectional: false, Cancel);
        await sender.WriteAsync(new byte[1_000_000], endStream: false); // Fills MsQuic's buffer, so the next write waits.
        ValueTask writing = sender.WriteAsync(new byte[1], endStream: false);
        QuicStream receiver = await _server.AcceptStreamAsync(Cancel);

        receiver.StopReading(0x1);

        Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(async () => await writing)).ErrorCode);
        Assert.Equal(0x1ul, (await Assert.ThrowsAsync<QuicException>(async () => await sender.WriteAsync(new byte[1], endStream: false))).ErrorCode);
        await Assert.ThrowsAsync<QuicException>(async () => await receiver.ReadAsync(new byte[1]));
    }

    [Fact]
    public async Task Ending_a_direction_early_fails_what_waits_on_it()
    {
        QuicStream stream = await _client.OpenStreamAsync(bidirectional: true, Cancel);
        ValueTask<int> reading = stream.ReadAsync(new byte[1]);

        await stream.WriteAsync(new byte[1_000_000], endStream: false); // Fills MsQuic's buffer, so the next write waits.
        ValueTask writing = stream.WriteAsync(new byte[1], endStream: false);

        stream.StopReading(0x1);
        stream.Reset(0x1);

        await Assert.ThrowsAsync<QuicException>(async () => await reading);
        await Assert.ThrowsAsync<QuicException>(async () => await writing);
    }

    [Fact]
    public async Task Streams_end_with_their_connection()
    {
        QuicStream stream = await _client.OpenStreamAsync(bidirectional: true, Cancel);
        ValueTask<int> reading = stream.ReadAsync(new byte[1]);
        await stream.WriteAsync(new byte[1_000_000], endStream: false); // Fills MsQuic's buffer, so the next write waits.
        ValueTask writing = stream.WriteAsync(new byte[1], endStream: false);
        Task<QuicStream> accepting = _client.AcceptStreamAsync(Cancel);

        await _server.CloseAsync(0x3);

        Assert.Equal(0x3ul, (await Assert.ThrowsAsync<QuicException>(() => accepting)).ErrorCode);
        Assert.Equal(0x3ul, (await Assert.ThrowsAsync<QuicException>(() => _client.OpenStreamAsync(bidirectional: true, Cancel))).ErrorCode);
        Assert.Equal(0x3ul, (await Assert.ThrowsAsync<QuicException>(async () => await reading)).ErrorCode);
        Assert.Equal(0x3ul, (await Assert.ThrowsAsync<QuicException>(async () => await writing)).ErrorCode);
        Assert.Equal(0x3ul, (await Assert.ThrowsAsync<QuicException>(async () => await stream.WriteAsync(new byte[1], endStream: false))).ErrorCode);
    }

    private static async Task<byte[]> ReadToEndAsync(QuicStream stream, int bufferSize)
    {
        var received = new MemoryStream();
        byte[] buffer = new byte[bufferSize];
        while (await stream.ReadAsync(buffer) is > 0 and int count)
        {
            received.Write(buffer, 0, count);
        }

        return received.ToArray();
    }
}
