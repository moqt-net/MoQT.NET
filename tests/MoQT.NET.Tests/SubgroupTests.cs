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
    public async Task An_object_has_to_come_after_the_last_one()
    {
        var writer = new SubgroupWriter(await OpenAsync(), Header(hasProperties: false));
        await writer.WriteAsync(4, default);

        await Assert.ThrowsAsync<OverflowException>(async () => await writer.WriteAsync(4, default));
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

        Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);
    }

    private static SubgroupHeader Header(bool hasProperties) =>
        new(TrackAlias: 7, GroupId: 5, SubgroupId: 0, Priority: null, hasProperties, EndsGroup: false, StartsSubgroup: false);

    private Task<ITransportStream> OpenAsync() => _client.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);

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
