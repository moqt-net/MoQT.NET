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
        var reader = new TransportReader(new TestStream([.. Convert.FromHexString("af0000020102" + "030000" + "04ffff"), .. big], atATime), MoqtDraft.Draft22);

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
    public async Task A_stream_that_ends_inside_a_message_breaks_a_rule(string bytes)
    {
        var reader = new TransportReader(new TestStream(Convert.FromHexString(bytes), atATime: 1), MoqtDraft.Draft22);

        SessionException error = await Assert.ThrowsAsync<SessionException>(async () =>
        {
            await reader.ReadNumberAsync();
            await reader.ReadBodyAsync();
        });

        Assert.Equal(0x300ul, error.ErrorCode);
    }

    [Fact]
    public async Task Memory_is_taken_for_the_bytes_that_arrive_and_not_for_the_length_they_claim()
    {
        var reader = new TransportReader(new TestStream(Convert.FromHexString("03ffff" + "00"), atATime: 1), MoqtDraft.Draft22);
        await reader.ReadNumberAsync();
        long before = GC.GetAllocatedBytesForCurrentThread();

        await Assert.ThrowsAsync<SessionException>(() => reader.ReadBodyAsync().AsTask());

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
        var reader = new TransportReader(new TestStream(messages, atATime: 100), MoqtDraft.Draft22);
        await reader.ReadNumberAsync();
        await reader.ReadBodyAsync(); // The runtime allocates once for the first call.
        long before = GC.GetAllocatedBytesForCurrentThread();

        int read = 1;
        while (await reader.ReadNumberAsync() is not null)
        {
            await reader.ReadBodyAsync();
            read++;
        }

        Allocations.AssertNoneSince(before);
        Assert.Equal(1000, read);
    }

    // Draft 23, section "Control Messages": the length is a variable-length integer.
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(200)]
    [InlineData(16_384)]
    [InlineData(65_535)]
    public async Task A_draft_23_message_length_is_a_variable_length_integer(int length)
    {
        byte[] body = new byte[length];
        new Random(23).NextBytes(body);
        var writer = new MessageWriter(Drafts.Get(23));
        writer.Begin(0x2F00);
        writer.WriteRaw(body);
        writer.End();
        var reader = new TransportReader(new TestStream(writer.Written.ToArray(), atATime: 1), Drafts.Get(23));

        Assert.Equal(0x2F00ul, await reader.ReadNumberAsync());
        Assert.Equal(body, (await reader.ReadBodyAsync()).ToArray());
        Assert.Null(await reader.ReadNumberAsync());
    }

    // Draft 23, section "MAX_CONTROL_MESSAGE_SIZE": a longer message closes the session with FIELD_LENGTH_EXCEEDED.
    [Fact]
    public async Task A_draft_23_message_longer_than_the_limit_breaks_a_rule()
    {
        var reader = new TransportReader(new TestStream(Convert.FromHexString("03" + "c10000"), atATime: 1), Drafts.Get(23));

        await reader.ReadNumberAsync();
        SessionException error = await Assert.ThrowsAsync<SessionException>(() => reader.ReadBodyAsync().AsTask());

        Assert.Equal(0x401ul, error.ErrorCode);
    }
}
