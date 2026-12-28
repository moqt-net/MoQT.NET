namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Subgroup Header".
public class SubgroupHeaderTests
{
    [Theory]
    [InlineData("300705", 0, null, false, false, false)] // Subgroup 0 and the default priority.
    [InlineData("320705", null, null, false, false, false)] // The subgroup is named after its first object.
    [InlineData("34070503", 3, null, false, false, false)]
    [InlineData("10070580", 0, 128, false, false, false)]
    [InlineData("1407050380", 3, 128, false, false, false)]
    [InlineData("310705", 0, null, true, false, false)]
    [InlineData("380705", 0, null, false, true, false)]
    [InlineData("700705", 0, null, false, false, true)]
    [InlineData("5d07050380", 3, 128, true, true, true)]
    public async Task The_type_says_which_fields_there_are(
        string bytes, int? subgroup, int? priority, bool hasProperties, bool endsGroup, bool startsSubgroup)
    {
        var header = new SubgroupHeader(TrackAlias: 7, GroupId: 5, (ulong?)subgroup, (byte?)priority, hasProperties, endsGroup, startsSubgroup);
        var writer = new MessageWriter();

        header.Write(writer);

        Assert.Equal(bytes, Convert.ToHexStringLower(writer.Written));
        Assert.Equal(header, await ReadAsync(writer.Written.ToArray()));
    }

    // Subgroup mode 3, bit 4 missing, and 128 or more.
    [Theory]
    [InlineData(0x16, false)]
    [InlineData(0x7f, false)]
    [InlineData(0x0f, false)]
    [InlineData(0x20, false)]
    [InlineData(0x90, false)]
    [InlineData(0x2f00, false)]
    [InlineData(0x10, true)]
    [InlineData(0x7d, true)]
    public void Some_types_are_not_subgroups(ulong type, bool isSubgroup) =>
        Assert.Equal(isSubgroup, SubgroupHeader.IsType(type));

    [Theory]
    [InlineData("10")]
    [InlineData("1007")]
    [InlineData("100705")]
    [InlineData("34070581")]
    public async Task A_header_that_ends_early_is_a_protocol_violation(string bytes) =>
        Assert.Equal(
            SessionError.ProtocolViolation,
            (await Assert.ThrowsAsync<SessionException>(async () => await ReadAsync(Convert.FromHexString(bytes)))).Error);

    private static async Task<SubgroupHeader> ReadAsync(byte[] bytes)
    {
        (InMemoryConnection client, InMemoryConnection server) = InMemoryConnection.CreatePair();
        ITransportStream stream = await client.OpenStreamAsync(bidirectional: false, priority: 0, TestContext.Current.CancellationToken);
        await stream.WriteAsync(bytes, endStream: true);
        var reader = new TransportReader(await server.AcceptStreamAsync(TestContext.Current.CancellationToken));
        return await SubgroupHeader.ReadAsync(reader, (await reader.ReadNumberAsync())!.Value);
    }
}
