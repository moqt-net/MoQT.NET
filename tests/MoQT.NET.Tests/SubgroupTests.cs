using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

// Drafts 18 and 22, sections "Subgroup Header" and "Closing Subgroup Streams", unless a test names another one.
public class SubgroupTests
{
    private readonly InMemoryConnection _client;
    private readonly InMemoryConnection _server;

    public SubgroupTests() => (_client, _server) = InMemoryConnection.CreatePair();

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // "The Object ID Delta + 1 is added to the previous Object ID", and an object without a payload has a status.
    [Theory]
    [InlineData(false, "300705" + "0402aabb" + "000161" + "060000" + "000003")]
    [InlineData(true, "310705" + "040002aabb" + "00020e100161" + "06000000" + "00000003")]
    public async Task Objects_are_written_one_after_another(bool hasProperties, string expected)
    {
        var writer = new SubgroupWriter(await OpenAsync(), Header(hasProperties));

        await writer.WriteAsync(4, new byte[] { 0xaa, 0xbb });
        await writer.WriteAsync(5, new byte[] { 0x61 }, properties: hasProperties ? new byte[] { 0x0e, 0x10 } : null);
        await writer.WriteAsync(12, default);
        await writer.WriteAsync(13, default, ObjectStatus.EndOfGroup);
        await writer.EndAsync();

        Assert.Equal(expected, Convert.ToHexStringLower(await ReadToEndAsync()));
    }

    [Fact]
    public async Task Objects_are_read_as_they_were_written()
    {
        byte[] big = new byte[100_000];
        new Random(22).NextBytes(big);
        var writer = new SubgroupWriter(await OpenAsync(), Header(hasProperties: true));
        Task writing = WriteAsync();
        SubgroupReader reader = await AcceptAsync();
        byte[] buffer = new byte[big.Length];

        Assert.Equal(7ul, reader.Header.TrackAlias);
        Assert.True(await reader.ReadAsync());
        Assert.Equal((0ul, ObjectStatus.Normal, 100_000ul), (reader.ObjectId, reader.Status, reader.PayloadLength));
        Assert.Equal([0x20, 0x10], reader.Properties.ToArray());
        int length = 0;
        while (await reader.ReadPayloadAsync(buffer.AsMemory(length)) is > 0 and int count)
        {
            length += count;
        }

        Assert.Equal(big, buffer);

        Assert.True(await reader.ReadAsync());
        Assert.Equal((3ul, 2ul, true), (reader.ObjectId, reader.PayloadLength, reader.Properties.IsEmpty));

        Assert.False(await reader.ReadAsync()); // Passes over the payload that nobody read, and the object that only has a status.
        Assert.Equal((4ul, ObjectStatus.EndOfTrack, 0ul), (reader.ObjectId, reader.Status, reader.PayloadLength));
        await writing;

        async Task WriteAsync()
        {
            await writer.WriteAsync(0, big, properties: new byte[] { 0x20, 0x10 });
            await writer.WriteAsync(3, new byte[] { 1, 2 });
            await writer.WriteAsync(4, default, ObjectStatus.EndOfTrack);
            await writer.EndAsync();
        }
    }

    [Theory]
    [InlineData("310705" + "00022010" + "0003", 0x202)] // Section "Object Properties": only a normal object can have them.
    [InlineData("310705" + "00022080" + "0161", 0x201)] // A property that ends early.
    [InlineData("300705" + "000001", 0x202)] // Section "Object Status": an unknown one.
    [InlineData("300705" + "0000", 0x203)] // It ends inside an object.
    [InlineData("300705" + "0002aa", 0x203)]
    [InlineData("300705" + "ffffffffffffffffff0161" + "000161", 0x400)] // An object ID over 2^64 - 1.
    public async Task Breaking_a_rule_closes_the_session(string bytes, ulong code)
    {
        ITransportStream stream = await OpenAsync();
        await stream.WriteAsync(Convert.FromHexString(bytes), endStream: true);
        SubgroupReader reader = await AcceptAsync();

        SessionException error = await Assert.ThrowsAsync<SessionException>(async () =>
        {
            while (await reader.ReadAsync())
            {
            }
        });

        Assert.Equal(code, error.ErrorCode);
    }

    [Theory]
    [InlineData("00ffffffffffffffffff", 64 << 10)]
    [InlineData("0002" + "0201" + "0100", 1)]
    public async Task Properties_have_a_limit(string bytes, int limit)
    {
        var reader = new SubgroupReader(
            new TransportReader(new TestStream(Convert.FromHexString(bytes), atATime: 100)), Header(hasProperties: true), options: new() { MaxObjectPropertiesSize = limit });

        SessionException error = await Assert.ThrowsAsync<SessionException>(async () => await reader.ReadAsync());

        Assert.Equal(SessionError.InternalError, error.Error);
    }

    [Fact]
    public async Task Only_a_broken_rule_is_reported_to_the_session()
    {
        var reported = new List<Exception>();
        var reader = new SubgroupReader(new TransportReader(new TestStream([0, 2, 0xaa], atATime: 100)), Header(hasProperties: false), error =>
        {
            reported.Add(error);
            return Task.CompletedTask;
        });
        await reader.ReadAsync();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await reader.ReadPayloadAsync(Memory<byte>.Empty));
        Assert.Empty(reported);

        Assert.Equal(1, await reader.ReadPayloadAsync(new byte[2]));
        SessionException error = await Assert.ThrowsAsync<SessionException>(async () => await reader.ReadPayloadAsync(new byte[2])); // Ends too early.
        Assert.Same(error, Assert.Single(reported));
    }

    [Fact]
    public async Task Cancelling_stops_the_sender()
    {
        ITransportStream sender = await OpenAsync();
        await sender.WriteAsync(new byte[] { 0x30, 7, 5 }, endStream: false);
        SubgroupReader reader = await AcceptAsync();
        ValueTask<bool> reading = reader.ReadAsync();

        reader.Cancel();

        await Assert.ThrowsAsync<QuicException>(async () => await reading);
        await Assert.ThrowsAsync<QuicException>(async () => await sender.WriteAsync(new byte[1], endStream: false));
    }

    [Fact]
    public async Task An_object_has_to_come_after_the_last_one()
    {
        var writer = new SubgroupWriter(await OpenAsync(), Header(hasProperties: false));
        await writer.WriteAsync(4, default);

        await Assert.ThrowsAsync<OverflowException>(async () => await writer.WriteAsync(4, default));
        await writer.WriteAsync(ulong.MaxValue, default);
        await Assert.ThrowsAsync<OverflowException>(async () => await writer.WriteAsync(0, default));
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(16 << 10, 1)]
    [InlineData((16 << 10) + 1, 1)] // This one isn't copied.
    [InlineData((64 << 10) + 1, 2)]
    public async Task The_fields_of_an_object_leave_with_its_payload(int size, int expected)
    {
        int writes = 0;
        int sent = 0;
        var writer = new SubgroupWriter(new TestStream([], atATime: 0, _ => writes++), Header(hasProperties: false), length => sent += length);

        await writer.WriteAsync(0, new byte[size]);

        Assert.Equal((expected, size), (writes, sent));
    }

    // A subscriber that takes too little in some time is given up, and a write only counts as a whole.
    [Theory]
    [InlineData(100, 160)]
    [InlineData(60_000, 16 << 10)]
    [InlineData(60_000, 20_000)]
    [InlineData(60_000, 64 << 10)]
    [InlineData(60_000, 200_000)]
    public async Task No_write_is_too_long(int first, int second)
    {
        var writes = new List<int>();
        int sent = 0;
        var writer = new SubgroupWriter(new TestStream([], atATime: 0, writes.Add), Header(hasProperties: false), length => sent += length);

        await writer.WriteAsync(0, new byte[first], moreFollows: true);
        Assert.Empty(writes);
        int room = writer.Room;
        await writer.WriteAsync(1, new byte[second]);

        Assert.InRange(writes.Max(), 1, (80 << 10) + 20); // With the fields.
        Assert.Equal(second <= room, writes.Count == 1);
        Assert.Equal(first + second, sent);
        Assert.False(writer.HasUnsent);
    }

#if DEBUG
    [Fact(Skip = "The compiler makes async methods allocate in debug builds.")]
#else
    [Fact]
#endif
    public async Task A_group_gives_its_memory_back()
    {
        const int Groups = 1000;
        var stream = new TestStream([], atATime: 0);
        byte[] payload = new byte[10_000];
        long before = GC.GetAllocatedBytesForCurrentThread();

        for (int i = 0; i < Groups; i++)
        {
            var writer = new SubgroupWriter(stream, Header(hasProperties: false));
            await writer.WriteAsync(0, payload);
            await writer.EndAsync();
        }

        Assert.InRange((GC.GetAllocatedBytesForCurrentThread() - before) / Groups, 0, 1000);
    }

#if DEBUG
    [Fact(Skip = "The compiler makes async methods allocate in debug builds.")]
#else
    [Fact]
#endif
    public async Task Writing_objects_allocates_nothing()
    {
        var writer = new SubgroupWriter(new TestStream([], atATime: 0), Header(hasProperties: true));
        byte[] payload = new byte[100];
        long before = GC.GetAllocatedBytesForCurrentThread();

        for (ulong id = 0; id < 1000; id++)
        {
            await writer.WriteAsync(id, payload, properties: payload.AsMemory(..2));
        }

        Allocations.AssertNoneSince(before);
    }

#if DEBUG
    [Fact(Skip = "The compiler makes async methods allocate in debug builds.")]
#else
    [Fact]
#endif
    public async Task Reading_objects_allocates_nothing()
    {
        byte[] first = Convert.FromHexString("310705" + "00022010" + "02aabb");
        byte[] next = Convert.FromHexString("00022010" + "02aabb");
        var stream = new TestStream([.. first, .. Enumerable.Repeat(next, 1000).SelectMany(bytes => bytes)], atATime: 100);
        var transportReader = new TransportReader(stream);
        var reader = new SubgroupReader(
            transportReader, await SubgroupHeader.ReadAsync(transportReader, (await transportReader.ReadNumberAsync())!.Value));
        await reader.ReadAsync();
        byte[] payload = new byte[2];
        long before = GC.GetAllocatedBytesForCurrentThread();

        while (await reader.ReadAsync())
        {
            await reader.ReadPayloadAsync(payload);
        }

        Allocations.AssertNoneSince(before);
        Assert.Equal(1000ul, reader.ObjectId);
    }

#if DEBUG
    [Fact(Skip = "The compiler makes async methods allocate in debug builds.")]
#else
    [Fact]
#endif
    public async Task Waiting_for_objects_allocates_nothing()
    {
        var stream = new WaitingStream();
        var reader = new SubgroupReader(new TransportReader(stream), Header(hasProperties: true));
        byte[] payload = new byte[2];
        long before = 0;

        for (int i = 0; i < 2000; i++)
        {
            before = i == 1000 ? GC.GetAllocatedBytesForCurrentThread() : before;
            ValueTask<bool> reading = reader.ReadAsync();
            ReadOnlySpan<byte> bytes = [0xbb, 0xcc, 0, 2, 0x22, 5, 3]; // What's left of the last payload, and then the next object.
            stream.Send(i == 0 ? bytes[2..] : bytes);
            Assert.True(reading.IsCompleted && await reading);
            ValueTask<int> readingPayload = reader.ReadPayloadAsync(payload);
            stream.Send([0xaa]);
            Assert.True(readingPayload.IsCompleted && await readingPayload == 1);
        }

        Allocations.AssertNoneSince(before);
    }

    // An application can get this wrong, and must not disturb anyone else's reads by it.
    [Fact]
    public async Task Awaiting_a_read_twice_or_two_at_once_is_an_error()
    {
        var stream = new WaitingStream();
        var reader = new SubgroupReader(new TransportReader(stream), Header(hasProperties: false));
        ValueTask<bool> first = reader.ReadAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await reader.ReadAsync());
        ValueTask<int> second = reader.ReadPayloadAsync(new byte[1]);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await second);
        stream.Send([0, 1]);
        Assert.True(await first);

        ValueTask<int> next = reader.ReadPayloadAsync(new byte[1]);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await first);
        stream.Send([0xaa]);

        Assert.Equal(1, await next);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await next);
    }

    // The state of a read is used again by later ones, also if the read failed.
    [Fact]
    public async Task A_read_that_fails_while_it_waits_leaves_the_next_ones_alone()
    {
        for (int i = 0; i < 100; i++)
        {
            var broken = new WaitingStream();
            var stream = new WaitingStream();
            ValueTask<bool> failing = new SubgroupReader(new TransportReader(broken), Header(hasProperties: true)).ReadAsync();
            var reader = new SubgroupReader(new TransportReader(stream), Header(hasProperties: true));
            ValueTask<bool> reading = reader.ReadAsync();

            broken.Send([7, 2]);
            broken.Fail(new QuicException("Reset there.", errorCode: 5));

            Assert.Equal(5ul, (await Assert.ThrowsAsync<QuicException>(async () => await failing)).ErrorCode);
            Assert.False(reading.IsCompleted);
            stream.Send([3, 0, 1]);
            Assert.True(await reading);
            Assert.Equal((3ul, 1ul, 0), (reader.ObjectId, reader.PayloadLength, reader.Properties.Length));
        }
    }

    private static SubgroupHeader Header(bool hasProperties) =>
        new(TrackAlias: 7, GroupId: 5, SubgroupId: 0, Priority: null, hasProperties, EndsGroup: false, StartsSubgroup: false);

    private Task<ITransportStream> OpenAsync() => _client.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);

    private async Task<SubgroupReader> AcceptAsync()
    {
        var reader = new TransportReader(await _server.AcceptStreamAsync(Cancel));
        return new(reader, await SubgroupHeader.ReadAsync(reader, (await reader.ReadNumberAsync())!.Value));
    }

    private async Task<byte[]> ReadToEndAsync()
    {
        ITransportStream stream = await _server.AcceptStreamAsync(Cancel);
        byte[] buffer = new byte[1000];
        int length = 0;
        while (await stream.ReadAsync(buffer.AsMemory(length)) is > 0 and int count)
        {
            length += count;
        }

        return buffer[..length];
    }
}
