using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

// Drafts 18, 22 and 23, section "Fetch Header". The bytes here start after the header, which is the type and the request ID.
public class FetchReaderTests
{
    private const string Max = "ffffffffffffffffff";

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    [InlineData(23)]
    public async Task Objects_are_read_as_they_were_written(int draft)
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair();
        var stream = new FetchStream(await client.OpenStreamAsync(bidirectional: false, priority: 0, Cancel), requestId: 6, Drafts.Get(draft));
        await stream.WriteAsync(group: 5, Create(0, subgroup: 0, priority: 128, [1]));
        await stream.WriteAsync(group: 5, Create(1, subgroup: 3, priority: 9, [2, 3], properties: [0x3C, 0x05]));
        await stream.WriteAsync(group: 5, Create(4, subgroup: null, priority: 0, []));
        await stream.WriteAsync(group: 5, Create(9, subgroup: 3, priority: 9, new byte[300]));
        stream.AddEnd();
        await stream.WriteAsync(group: 7, Create(2, subgroup: 0, priority: 128, [4]));
        stream.AddUnknown(new(8, 0));
        await stream.EndAsync();

        string objects = await ReadAsync(draft, new(await server.AcceptStreamAsync(Cancel), Drafts.Get(draft)), headerLength: 2);

        Assert.Equal("5/0/0@128: 1, 5/3/1@9: 2 3C05, 5//4@0: 0, 5/3/9@9: 300, 7/0/2@128: 1, incomplete", objects);
    }

    // Section "Flags". The objects here have no payload, which ends the bytes of each with 00. There's no status after that.
    [Theory]
    [InlineData(18, "1f0503010900" + "110000" + "0000" + "0100", "5/3/1@9: 0, 5/3/2@0: 0, 5/0/3@0: 0, 5/0/4@0: 0")] // 0x01: the subgroup of the last one.
    [InlineData(23, "1f0503010900" + "0200" + "0200", "5/3/1@9: 0, 5/4/2@9: 0, 5/5/3@9: 0")] // 0x02: the one after that.
    [InlineData(18, "1c05010900" + "4300" + "080100" + "040200" + "0c000000", "5/0/1@9: 0, 5//2@9: 0, 7/0/3@9: 0, 7/0/5@9: 0, 8/0/0@9: 0")] // 0x40: no subgroup.
    [InlineData(22, "1c05010900" + "040200", "5/0/1@9: 0, 5/0/3@9: 0")]
    [InlineData(23, "1c05010900" + "040200", "5/0/1@9: 0, 5/0/5@9: 0")] // It counts from the next possible one.
    public async Task Fields_can_be_left_out(int draft, string bytes, string expected) => Assert.Equal(expected, await ReadAsync(draft, bytes));

    // Section "End of Range". What doesn't exist (0x8C) isn't missing. What is unknown (0x10C), timed out (0x20C) or gone (0x40C) is,
    // and nothing after that is read. An object after a range takes the numbers from there, and its subgroup and priority from the last object.
    [Theory]
    [InlineData(18, "1f0503010900" + "808c0507" + "0100", "5/3/1@9: 0, 5/3/8@9: 0")]
    [InlineData(18, "1f0503010900" + "808c0501" + "0100", "5/3/1@9: 0, 5/3/2@9: 0")] // An empty one does no harm.
    [InlineData(22, "1f0503010900" + "810c0507" + "0100", "5/3/1@9: 0, incomplete")]
    [InlineData(22, "1f0503010900" + "820c0507" + "0100", "5/3/1@9: 0, incomplete")]
    [InlineData(23, "1f0503010900" + "840c0005" + "0100", "5/3/1@9: 0, incomplete")]
    [InlineData(23, "1f0503010900" + "808c0005" + "0100", "5/3/1@9: 0, 5/3/8@9: 0")] // Draft 23, section "ID Decoding": only the first has absolute numbers.
    [InlineData(23, "1f0503010900" + "808c0207" + "0100", "5/3/1@9: 0, 7/3/8@9: 0")]
    [InlineData(23, "808c0507" + "1c00000900", "6/0/0@9: 0")]
    [InlineData(23, "808c0007" + "100900", "0/0/8@9: 0")]
    [InlineData(23, "1c05010900" + "8080" + "0c000000" + "8081", "5/0/1@9: 0, 6/0/0@9: 0")] // The end of a group, and of the track.
    public async Task Ranges_and_ends_are_passed_over(int draft, string bytes, string expected) => Assert.Equal(expected, await ReadAsync(draft, bytes));

    // Otherwise whoever asked for these objects would start in the middle.
    [Theory]
    [InlineData("1c05010900", true)]
    [InlineData("808c0507", true)]
    [InlineData("810c0507", false)]
    [InlineData("", false)]
    public async Task The_start_can_be_missing(string bytes, bool hasStart)
    {
        var stream = new TestStream(Convert.FromHexString(bytes), atATime: 1);

        Assert.Equal(hasStart, await new FetchReader(new TransportReader(stream, MoqtDraft.Draft18), MoqtDraft.Draft18).HasStartAsync());
    }

    [Fact]
    public async Task Nothing_is_read_after_missing_objects()
    {
        var stream = new TestStream(Convert.FromHexString("810c0507" + "1c06000900"), atATime: 1);

        await Assert.ThrowsAsync<QuicException>(async () => await new FetchReader(new TransportReader(stream, MoqtDraft.Draft18), MoqtDraft.Draft18).ReadAsync());

        Assert.True(stream.HasStopped);
    }

    [Theory]
    [InlineData(23, "14010900", 0x201)] // The first object has no last one to take its group from,
    [InlineData(23, "18050900", 0x201)] // or its number,
    [InlineData(23, "1d05010900", 0x201)] // or its subgroup,
    [InlineData(23, "1e05010900", 0x201)]
    [InlineData(23, "0c050100", 0x201)] // or its priority.
    [InlineData(23, "808c0507" + "1d00010900", 0x201)] // A range doesn't have these two either.
    [InlineData(23, "808c0507" + "0c000100", 0x201)]
    [InlineData(23, "5c05010900" + "0100", 0x201)] // The last object was sent in a datagram, so it has no subgroup.
    [InlineData(18, "820c0507", 0x201)] // Types that the draft doesn't have
    [InlineData(22, "840c0507", 0x201)]
    [InlineData(22, "1c05010900" + "8080", 0x201)]
    [InlineData(22, "1c05010900" + "8081", 0x201)]
    [InlineData(23, "8082", 0x201)]
    [InlineData(23, "8080", 0x201)] // There's no object that could be the last one.
    [InlineData(18, "1c05" + Max + "0900" + "0000", 0x400)] // Numbers over 2^64 - 1
    [InlineData(18, "1c05010900" + "04" + Max + "00", 0x400)]
    [InlineData(18, "1c" + Max + "010900" + "0c000000", 0x400)]
    [InlineData(18, "1f05" + Max + "010900" + "0200", 0x400)]
    [InlineData(23, "1c05010900" + "04" + Max + "00", 0x400)]
    [InlineData(23, "1c05010900" + "808c00" + Max, 0x400)]
    [InlineData(23, "1c05010900" + "808c" + Max + "00", 0x400)]
    [InlineData(23, "1c05010900" + "8080" + "0000", 0x400)]
    [InlineData(18, "1c0501", 0x203)] // It ends inside an object.
    [InlineData(18, "1c05010902aa", 0x203)]
    public async Task Breaking_a_rule_closes_the_session(int draft, string bytes, ulong code) =>
        Assert.Equal(code, (await Assert.ThrowsAsync<SessionException>(() => ReadAsync(draft, bytes))).ErrorCode);

    // Section "Malformed Tracks". In draft 23, the numbers can only go up.
    [Theory]
    [InlineData("1c05010900" + "040000")] // The same object again
    [InlineData("1c05010900" + "808c0507" + "040000")] // One that doesn't exist
    [InlineData("1c05010900" + "808c0500")] // A range that ends before the last object
    public async Task A_track_that_goes_back_is_malformed(string bytes) => await Assert.ThrowsAsync<MalformedTrackException>(() => ReadAsync(draft: 18, bytes));

    private static KeptObject Create(ulong id, ulong? subgroup, byte priority, byte[] payload, byte[]? properties = null)
    {
        var item = new QueuedObject();
        item.Fill(id, payload, since: 0, uses: 1, properties: properties);
        return new(item, subgroup, priority);
    }

    private static Task<string> ReadAsync(int draft, string bytes) => ReadAsync(draft, new TransportReader(new TestStream(Convert.FromHexString(bytes), atATime: 1), Drafts.Get(draft)));

    /// <summary>Returns the group, subgroup, number and priority of each object, and then its length and properties.</summary>
    private static async Task<string> ReadAsync(int draft, TransportReader stream, int headerLength = 0)
    {
        await stream.SkipAsync((ulong)headerLength);
        var fetch = new FetchReader(stream, Drafts.Get(draft));
        var reader = new SubgroupReader(stream, default, fetch: fetch);
        List<string> objects = [];
        try
        {
            while (await reader.ReadAsync())
            {
                string properties = Convert.ToHexString(reader.Properties.Span);
                objects.Add($"{reader.Group}/{reader.Header.SubgroupId}/{reader.ObjectId}@{reader.Header.Priority}: {reader.PayloadLength} {properties}".TrimEnd());
            }
        }
        catch (QuicException e) when (e.ErrorCode == 0x6) // Section "Stream Reset Error Codes": UNKNOWN_OBJECT_STATUS
        {
            objects.Add("incomplete");
        }

        return string.Join(", ", objects);
    }
}
