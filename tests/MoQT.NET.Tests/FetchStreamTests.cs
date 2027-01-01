namespace MoQT.NET.Tests;

// Drafts 18, 22 and 23, section "Fetch Header".
public class FetchStreamTests
{
    private const string Header = "0506"; // For request 6.

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Section "Flags": without an Object ID Delta, the number is the last one plus 1. Draft 23 counts a delta from the one after that.
    [Theory]
    [InlineData(18, "03")]
    [InlineData(22, "03")]
    [InlineData(23, "01")]
    public async Task Each_object_says_what_cant_be_known_from_the_last_one(int draft, string gap)
    {
        string bytes = await WriteAsync(draft, async stream =>
        {
            await stream.WriteAsync(group: 5, Object(0, subgroup: 0, priority: 128, [1]));
            await stream.WriteAsync(group: 5, Object(1, subgroup: 3, priority: 9, [2, 3], properties: [0x3C, 0x05]));
            await stream.WriteAsync(group: 5, Object(4, subgroup: null, priority: 0, [])); // It was sent in a datagram.
            await stream.WriteAsync(group: 7, Object(2, subgroup: 0, priority: 128, [4]));
        });

        Assert.Equal($"{Header} 1c0500800101 330309023c05020203 54{gap}0000 1c0102800104".Replace(" ", ""), bytes);
    }

    // Section "End of Range": everything up to there that wasn't sent is unknown (0x10C). Draft 23, section "ID Decoding": only the first range has absolute numbers.
    [Theory]
    [InlineData(18, "0503", "0600")]
    [InlineData(22, "0503", "0600")]
    [InlineData(23, "0002", "0100")]
    public async Task What_isnt_known_is_said(int draft, string sameGroup, string nextGroup)
    {
        string bytes = await WriteAsync(draft, async stream =>
        {
            stream.AddUnknown(new(4, ulong.MaxValue));
            await stream.WriteAsync(group: 5, Object(0, subgroup: 0, priority: 128, [1]));
            stream.AddUnknown(new(5, 3));
            await stream.WriteAsync(group: 5, Object(4, subgroup: 0, priority: 128, [2]));
            stream.AddUnknown(new(6, 0));
        });

        Assert.Equal($"{Header} 810c04ffffffffffffffffff 1c0000800101 810c{sameGroup} 10800102 810c{nextGroup}".Replace(" ", ""), bytes);
    }

    // Section "Object Status": it's "absent in Objects delivered via a FETCH". Draft 23, section "Prior Object Fields": the last object of a group or the track is followed by 0x80 or 0x81.
    [Theory]
    [InlineData(18, false, "")]
    [InlineData(22, true, "")]
    [InlineData(23, false, "8080")]
    [InlineData(23, true, "8081")]
    public async Task Only_draft_23_says_where_a_group_ends(int draft, bool endsTrack, string end)
    {
        KeptObject ending = Object(1, subgroup: 0, priority: 128, [], status: endsTrack ? ObjectStatus.EndOfTrack : ObjectStatus.EndOfGroup);
        KeptObject other = Object(1, subgroup: 0, priority: 128, [], status: endsTrack ? ObjectStatus.EndOfGroup : ObjectStatus.EndOfTrack);

        string bytes = await WriteAsync(draft, async stream =>
        {
            await stream.WriteAsync(group: 5, Object(0, subgroup: 0, priority: 128, [1]));
            await stream.WriteAsync(group: 6, other); // It has no objects yet.
            await stream.WriteAsync(group: 5, ending);
            await stream.WriteAsync(group: 6, Object(0, subgroup: 0, priority: 128, [1]));
            stream.AddUnknown(new(6, 1)); // The last object may be one of these.
            await stream.WriteAsync(group: 6, ending);
        });

        Assert.StartsWith($"{Header}1c0500800101{end}1c0000800101810c", bytes);
        Assert.Equal(draft == 23, bytes.EndsWith("810c0000", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(5, 1)]
    [InlineData(5, 0)]
    [InlineData(4, 2)]
    public async Task Objects_have_to_be_in_order(ulong group, ulong id) => await WriteAsync(draft: 18, async stream =>
    {
        await stream.WriteAsync(group: 5, Object(1, subgroup: 0, priority: 128, [1]));
        await Assert.ThrowsAsync<OverflowException>(async () => await stream.WriteAsync(group, Object(id, subgroup: 0, priority: 128, [1])));
    });

    [Fact]
    public async Task Nothing_follows_the_end_of_a_group() => await WriteAsync(draft: 23, async stream =>
    {
        await stream.WriteAsync(group: 5, Object(1, subgroup: 0, priority: 128, [1]));
        await stream.WriteAsync(group: 5, Object(2, subgroup: 0, priority: 128, [], status: ObjectStatus.EndOfGroup));
        await Assert.ThrowsAsync<OverflowException>(async () => await stream.WriteAsync(group: 5, Object(3, subgroup: 0, priority: 128, [1])));
    });

    private static KeptObject Object(ulong id, ulong? subgroup, byte priority, byte[] payload, byte[]? properties = null, ObjectStatus status = ObjectStatus.Normal)
    {
        var item = new QueuedObject();
        item.Fill(id, payload, since: 0, uses: 1, status: status, properties: properties);
        return new(item, subgroup, priority);
    }

    /// <summary>Returns everything that the other side gets.</summary>
    private static async Task<string> WriteAsync(int draft, Func<FetchStream, Task> write)
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair();
        var stream = new FetchStream(
            await client.OpenStreamAsync(bidirectional: false, priority: 0, Cancel), requestId: 6, Drafts.Get(draft));
        await write(stream);
        await stream.EndAsync();

        ITransportStream received = await server.AcceptStreamAsync(Cancel);
        byte[] bytes = new byte[1000];
        int length = 0;
        while (await received.ReadAsync(bytes.AsMemory(length)) is > 0 and int count)
        {
            length += count;
        }

        return Convert.ToHexStringLower(bytes.AsSpan(0, length));
    }
}
