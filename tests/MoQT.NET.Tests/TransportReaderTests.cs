namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Control Messages": a type, 16 bits for the length of the body, then the body.
public class TransportReaderTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(1000)]
    [InlineData(100_000)]
    public async Task Messages_are_read_however_their_bytes_arrive(int atATime)
    {
        byte[] big = new byte[65_535];
        new Random(22).NextBytes(big);
        var reader = new TransportReader(new TestStream([.. Convert.FromHexString("af0000020102" + "030000" + "04ffff"), .. big], atATime));

        Assert.Equal(0x2F00ul, await reader.ReadNumberAsync());
        Assert.Equal([1, 2], (await reader.ReadBodyAsync()).ToArray());
        Assert.Equal(0x3ul, await reader.ReadNumberAsync());
        Assert.True((await reader.ReadBodyAsync()).IsEmpty);
        Assert.Equal(0x4ul, await reader.ReadNumberAsync());
        Assert.Equal(big, (await reader.ReadBodyAsync()).ToArray());
        Assert.Null(await reader.ReadNumberAsync());
        Assert.Null(await reader.ReadNumberAsync());
    }

    [Theory]
    [InlineData("af")]
    [InlineData("af00")]
    [InlineData("af0000")]
    [InlineData("af000002")]
    [InlineData("af00000201")]
    public async Task A_stream_that_ends_inside_a_message_is_a_protocol_violation(string bytes)
    {
        var reader = new TransportReader(new TestStream(Convert.FromHexString(bytes), atATime: 1));

        var error = await Assert.ThrowsAsync<MoqtException>(async () =>
        {
            await reader.ReadNumberAsync();
            await reader.ReadBodyAsync();
        });

        Assert.Equal(SessionError.ProtocolViolation, error.Error);
    }

    [Fact]
    public async Task Memory_is_taken_for_the_bytes_that_arrive_and_not_for_the_length_they_claim()
    {
        var reader = new TransportReader(new TestStream(Convert.FromHexString("03ffff" + "00"), atATime: 1));
        await reader.ReadNumberAsync();
        long before = GC.GetAllocatedBytesForCurrentThread();

        await Assert.ThrowsAsync<MoqtException>(() => reader.ReadBodyAsync().AsTask());

        Assert.InRange(GC.GetAllocatedBytesForCurrentThread() - before, 0, 20_000);
    }

#if DEBUG
    [Fact(Skip = "The compiler makes async methods allocate in debug builds.")]
#else
    [Fact]
#endif
    public async Task Reading_messages_allocates_nothing()
    {
        byte[] messages = [.. Enumerable.Repeat(Convert.FromHexString("af0000020102"), 1000).SelectMany(message => message)];
        var reader = new TransportReader(new TestStream(messages, atATime: 100));
        await reader.ReadNumberAsync();
        long before = GC.GetAllocatedBytesForCurrentThread();

        int read = 0;
        do
        {
            await reader.ReadBodyAsync();
            read++;
        }
        while (await reader.ReadNumberAsync() is not null);

        Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);
        Assert.Equal(1000, read);
    }

    /// <summary>Hands out its bytes a few at a time, then ends.</summary>
    private sealed class TestStream(byte[] bytes, int atATime) : ITransportStream
    {
        private int _position;

        public bool IsBidirectional => false;

        public ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream) => throw new NotSupportedException();

        public ValueTask<int> ReadAsync(Memory<byte> buffer)
        {
            int count = Math.Min(Math.Min(atATime, buffer.Length), bytes.Length - _position);
            bytes.AsMemory(_position, count).CopyTo(buffer);
            _position += count;
            return ValueTask.FromResult(count);
        }
    }
}
