using System.Buffers;
using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public sealed class QuicStreamTests : TransportTests, IAsyncLifetime
{
    private static readonly MoqtOptions s_defaults = new() { Drafts = [MoqtDraft.Draft22] }; // The raw bytes below are drafts 18 and 22 framing.

    private readonly X509Certificate2 _certificate = TestCertificate.Create();
    private readonly string _trustedFile = Path.GetTempFileName();
    private TestListener _listener = null!;
    private QuicConnection _client = null!;
    private QuicConnection _server = null!;

    public async ValueTask InitializeAsync()
    {
        File.WriteAllText(_trustedFile, _certificate.ExportCertificatePem());
        _listener = new(s_defaults, _certificate);
        _client = await ConnectAsync();
        _server = await _listener.AcceptAsync(Cancel);
        (Client, Server) = (_client, _server);
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
        await _server.DisposeAsync();
        _listener.Dispose();
        _certificate.Dispose();
        File.Delete(_trustedFile);
    }

    // MsQuic can forget to hand over what arrives just while it's told that earlier bytes were taken. This brings that about by making it wait in between.
    // Nothing tells when it has bytes that it can't hand over yet, so there are short waits for that. If one is too short, this checks less, but never fails for it.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Bytes_that_arrive_while_others_are_taken_are_handed_over(bool ends)
    {
        const int Large = 100_000; // So much that the other side has to wait until some is taken.
        QuicStream[] senders = new QuicStream[3], receivers = new QuicStream[3];
        Task[] writing = [Task.CompletedTask, Task.CompletedTask, Task.CompletedTask];
        for (int i = 0; i < 3; i++)
        {
            senders[i] = await _client.OpenStreamAsync(bidirectional: false, Cancel);
            await senders[i].WriteAsync(new byte[1], endStream: false);
            receivers[i] = await _server.AcceptStreamAsync(Cancel);
            Assert.Equal(1, await receivers[i].ReadAsync(new byte[1]));
        }

        Task<int> reading;
        using (var second = new BlockingMemory())
        {
            _ = receivers[1].ReadAsync(second.Memory).AsTask();
            using (var first = new BlockingMemory())
            {
                _ = receivers[0].ReadAsync(first.Memory).AsTask();
                await SendAsync(2, Large);
                await SendAsync(0, 1);
                await first.IsReached.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
                await SendAsync(1, 1);
                await SendAsync(2, 1);
            }

            await second.IsReached.WaitAsync(TimeSpan.FromSeconds(5), Cancel); // Before MsQuic hands over the byte on the last stream.
            await SendAsync(2, 1, ends);
            reading = receivers[2].ReadAsync(new byte[2 * Large]).AsTask();
        }

        int read = 0;
        while ((read += await reading.WaitAsync(TimeSpan.FromSeconds(5), Cancel)) < Large + 2)
        {
            reading = receivers[2].ReadAsync(new byte[2 * Large]).AsTask();
        }

        await Task.WhenAll(writing);

        async Task SendAsync(int stream, int length, bool end = false)
        {
            writing[stream] = WriteAfterAsync(writing[stream]); // It can't complete yet if MsQuic uses one thread for both sides.
            await Task.Delay(50, Cancel);

            async Task WriteAfterAsync(Task last)
            {
                await last;
                await senders[stream].WriteAsync(new byte[length], end);
            }
        }
    }

    // MsQuic can still have to note that bytes were taken when their stream ends. As above, it's made to wait in between, and short waits bring about the order.
    // That only works if it uses different threads for both sides, so there are several connections.
    [Fact]
    public async Task A_stream_can_end_while_MsQuic_is_told_that_bytes_were_taken()
    {
        const int Large = 100_000; // So much that the other side has to wait until some is taken.
        for (int attempt = 0; attempt < 8; attempt++)
        {
            await using QuicConnection client = await ConnectAsync();
            await using QuicConnection server = await _listener.AcceptAsync(Cancel);
            QuicStream[] senders = new QuicStream[3], receivers = new QuicStream[3];
            for (int i = 0; i < 3; i++)
            {
                senders[i] = await client.OpenStreamAsync(bidirectional: false, Cancel);
                await senders[i].WriteAsync(new byte[1], endStream: false);
                receivers[i] = await server.AcceptStreamAsync(Cancel);
                Assert.Equal(1, await receivers[i].ReadAsync(new byte[1]));
            }

            await senders[2].WriteAsync(new byte[Large], endStream: false);
            await Wait.UntilAsync(() => receivers[2].UnreadLength == Large);
            using (var second = new BlockingMemory())
            {
                _ = receivers[1].ReadAsync(second.Memory).AsTask();
                using (var first = new BlockingMemory())
                {
                    _ = receivers[0].ReadAsync(first.Memory).AsTask();
                    _ = senders[0].WriteAsync(new byte[1], endStream: false).AsTask();
                    await first.IsReached.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
                    _ = senders[1].WriteAsync(new byte[1], endStream: false).AsTask();
                    await Task.Delay(20, Cancel);
                    _ = senders[2].WriteAsync(new byte[1], endStream: false).AsTask();
                    await Task.Delay(20, Cancel);
                }

                await second.IsReached.WaitAsync(TimeSpan.FromSeconds(5), Cancel); // Before MsQuic hands over the byte on the last stream.
                senders[2].Reset(0x1);
                await Task.Delay(20, Cancel);
                Assert.InRange(await receivers[2].ReadAsync(new byte[2 * Large]), Large, Large + 1);
            }

            await receivers[2].ReadingEnded.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
            await (await client.OpenStreamAsync(bidirectional: false, Cancel)).WriteAsync(new byte[1], endStream: false); // The connection still works.
            Assert.Equal(1, await (await server.AcceptStreamAsync(Cancel)).ReadAsync(new byte[1]));
        }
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
        for (int i = 1; i < s_defaults.MaxInboundUnidirectionalStreams; i++)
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
        ushort[] priorities = [0, 0, ushort.MaxValue];
        var arrived = new ConcurrentQueue<ushort>();
        List<QuicStream> senders = [];
        List<Task> reading = [];
        foreach (ushort priority in priorities)
        {
            (QuicStream sender, QuicStream receiver) = await OpenAsync(_client, _server, priority);
            senders.Add(sender);
            reading.Add(receiver.ReadAsync(new WatchedMemory(() => arrived.Enqueue(priority)).Memory).AsTask());
        }

        // MsQuic sends on the thread that also brings events. Holding it here lets every write wait in line first.
        using var held = new SemaphoreSlim(0);
        using var letGo = new ManualResetEventSlim();
        (QuicStream waker, QuicStream woken) = await OpenAsync(_server, _client);
        ValueTask<int> holding = woken.ReadAsync(new WatchedMemory(() =>
        {
            held.Release();
            letGo.Wait();
        }).Memory);
        await waker.WriteAsync(new byte[1], endStream: false);
        await held.WaitAsync(Cancel);
        Task[] writing = [.. senders.Select(sender => sender.WriteAsync(new byte[60_000], endStream: false).AsTask())];
        letGo.Set();

        await Task.WhenAll([.. reading, .. writing, holding.AsTask()]);
        Assert.Equal(ushort.MaxValue, arrived.First());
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

    // RFC 9000, section 10.2: closing a connection ends all its streams at once, and nothing says whether an application has read everything.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task What_has_arrived_can_be_read_after_the_other_side_closed(bool isWhole)
    {
        const int Early = 65_000;
        byte[] sent = RandomNumberGenerator.GetBytes(Early + 1000); // With the last ones, it's more than a stream takes ahead.
        QuicStream sender = await _client.OpenStreamAsync(bidirectional: false, Cancel);
        await sender.WriteAsync(sent.AsMemory(..Early), endStream: false);
        QuicStream receiver = await _server.AcceptStreamAsync(Cancel);
        byte[] received = new byte[100_000];
        int count = await receiver.ReadAsync(received.AsMemory(0, 100)); // The first bytes are read, and the rest waits.
        await Wait.UntilAsync(() => receiver.UnreadLength == Early - count);
        await sender.WriteAsync(sent.AsMemory(Early..), endStream: isWhole); // One packet, because MsQuic holds back whatever comes after it.
        await Wait.UntilAsync(() => receiver.UnreadLength == sent.Length - count);
        await _client.CloseAsync(errorCode: 0x3);
        await _server.Closed.WaitAsync(Cancel);

        for (int read = 1; read > 0 && count < sent.Length; count += read)
        {
            read = await receiver.ReadAsync(received.AsMemory(count, 7000));
        }

        Assert.Equal(sent, received[..count]);
        if (isWhole)
        {
            Assert.Equal(0, await receiver.ReadAsync(received));
        }
        else
        {
            Assert.Equal(0x3ul, (await Assert.ThrowsAsync<QuicException>(async () => await receiver.ReadAsync(received))).ErrorCode);
        }
    }

    [Theory]
    [InlineData("the other side resets the stream")]
    [InlineData("this side stops reading")]
    [InlineData("this side closes the connection")]
    [InlineData("this side stops reading after the other has closed the connection")]
    public async Task What_has_arrived_is_dropped_if(string something)
    {
        QuicStream sender = await _client.OpenStreamAsync(bidirectional: false, Cancel);
        await sender.WriteAsync(new byte[20_000], endStream: false);
        QuicStream receiver = await _server.AcceptStreamAsync(Cancel);
        Assert.Equal(1, await receiver.ReadAsync(new byte[1]));
        await Wait.UntilAsync(() => receiver.UnreadLength == 19_999);

        switch (something)
        {
            case "the other side resets the stream":
                sender.Reset(0x1);
                await Wait.UntilAsync(() => receiver.UnreadLength == 0);
                break;
            case "this side stops reading":
                receiver.StopReading(0x1);
                break;
            case "this side closes the connection":
                await _server.CloseAsync(errorCode: 0);
                break;
            default:
                await _client.CloseAsync(errorCode: 0);
                await _server.Closed.WaitAsync(Cancel);
                receiver.StopReading(0x1);
                break;
        }

        await Assert.ThrowsAsync<QuicException>(async () => await receiver.ReadAsync(new byte[1]));
    }

    // RFC 9000, section 4.6: a stream makes room for another one when it's over.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_short_stream_only_makes_room_for_another_one_once_it_has_been_read(bool endsWithBytes)
    {
        var arriving = new List<Task>();
        for (int i = 0; i < s_defaults.MaxInboundUnidirectionalStreams; i++)
        {
            QuicStream sender = await _client.OpenStreamAsync(bidirectional: false, Cancel);
            await sender.WriteAsync(new byte[1], endStream: endsWithBytes);
            if (!endsWithBytes)
            {
                await sender.WriteAsync(ReadOnlyMemory<byte>.Empty, endStream: true);
            }

            arriving.Add(sender.WritingEnded);
        }

        await Task.WhenAll(arriving).WaitAsync(Cancel);
        Task<QuicStream> another = _client.OpenStreamAsync(bidirectional: false, Cancel);
        await (await _server.OpenStreamAsync(bidirectional: false, Cancel)).WriteAsync(new byte[1], endStream: true);
        await _client.AcceptStreamAsync(Cancel); // If the other side had made room, this side would know by now.
        Assert.False(another.IsCompleted);

        Assert.Equal([0], await ReadToEndAsync(await _server.AcceptStreamAsync(Cancel), bufferSize: 10));
        await another.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
    }

    [Fact]
    public async Task Accepting_reading_and_stopping_are_safe_while_the_connection_closes()
    {
        byte[] sent = RandomNumberGenerator.GetBytes(30_000);
        var arriving = new List<Task>();
        for (int i = 0; i < 100; i++)
        {
            QuicStream sender = await _client.OpenStreamAsync(bidirectional: false, Cancel);
            await sender.WriteAsync(sent, endStream: true);
            arriving.Add(sender.WritingEnded);
        }

        await Task.WhenAll(arriving).WaitAsync(Cancel);
        Task[] reading = [.. Enumerable.Range(0, 100).Select(i => Task.Run(
            async () =>
            {
                QuicStream receiver = await _server.AcceptStreamAsync(Cancel);
                if (i % 3 == 0)
                {
                    await Task.Delay(i % 10, Cancel);
                    receiver.StopReading(0x1);
                    return;
                }

                Assert.Equal(sent, await ReadToEndAsync(receiver, bufferSize: 100 + i));
            },
            Cancel))];
        await _client.CloseAsync(errorCode: 0);

        await Task.WhenAll(reading).WaitAsync(TimeSpan.FromSeconds(10), Cancel);
    }

    /// <summary>Opens a stream and sends a byte on it, so that the other side has it too.</summary>
    private static async Task<(QuicStream Sender, QuicStream Receiver)> OpenAsync(
        QuicConnection from, QuicConnection to, ushort priority = QuicStream.DefaultPriority)
    {
        QuicStream sender = await from.OpenStreamAsync(bidirectional: false, Cancel, priority);
        await sender.WriteAsync(new byte[1], endStream: false);
        QuicStream receiver = await to.AcceptStreamAsync(Cancel);
        Assert.Equal(1, await receiver.ReadAsync(new byte[1]));
        return (sender, receiver);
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

    /// <summary>Room for one byte, which runs some code on MsQuic's thread when the byte arrives.</summary>
    private sealed class WatchedMemory(Action onArrival) : MemoryManager<byte>
    {
        private readonly byte[] _byte = new byte[1];

        public override Memory<byte> Memory => CreateMemory(_byte.Length);

        public override Span<byte> GetSpan()
        {
            onArrival();
            return _byte;
        }

        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }

    /// <summary>Room for one byte. Whoever writes it has to wait until this is disposed of.</summary>
    private Task<QuicConnection> ConnectAsync() =>
        QuicConnection.ConnectAsync("localhost", _listener.Port, new() { Drafts = [MoqtDraft.Draft22], TrustedCertificateFile = _trustedFile }, Cancel);

    private sealed class BlockingMemory : MemoryManager<byte>
    {
        private readonly TaskCompletionSource _isReached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim _release = new();

        public Task IsReached => _isReached.Task;

        public override Memory<byte> Memory => CreateMemory(1);

        public override Span<byte> GetSpan()
        {
            _isReached.TrySetResult();
            _release.Wait();
            return new byte[1];
        }

        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing) => _release.Set();
    }
}
