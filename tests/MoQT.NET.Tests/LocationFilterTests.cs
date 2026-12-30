namespace MoQT.NET.Tests;

public class LocationFilterTests
{
    // Draft 22, section "LOCATION FILTER Parameter". Draft 18, section "Subscription Filters", which has other types and a length first.
    [Theory]
    [InlineData(nameof(LocationFilterType.None), 0, 0, 0, 0, "00", null)]
    [InlineData(nameof(LocationFilterType.RelativeStart), 0, 0, 0, 0, "0100", "0101")]
    [InlineData(nameof(LocationFilterType.RelativeStart), 2, 0, 0, 0, "0102", null)]
    [InlineData(nameof(LocationFilterType.Start), 300, 4, 0, 0, "02812c04", "0403812c04")]
    [InlineData(nameof(LocationFilterType.GroupRange), 5, 6, 7, 0, "03050602", "0404050602")]
    [InlineData(nameof(LocationFilterType.Range), 5, 6, 7, 8, "0405060208", null)]
    [InlineData(nameof(LocationFilterType.NextObject), 0, 0, 0, 0, "05", "0102")]
    public void Filters_are_written_as_each_draft_says(
        string type, ulong group, ulong item, ulong endGroup, ulong endObject, string draft22, string? draft18)
    {
        var filter = new LocationFilter(Enum.Parse<LocationFilterType>(type), new(group, item), new(endGroup, endObject));

        Check(MoqtDraft.Draft22, draft22);
        if (draft18 is null)
        {
            Assert.Throws<NotSupportedException>(() => MoqtDraft.Draft18.WriteFilter(new MessageWriter(), filter));
        }
        else
        {
            Check(MoqtDraft.Draft18, draft18);
        }

        void Check(MoqtDraft draft, string expected)
        {
            var writer = new MessageWriter();
            draft.WriteFilter(writer, filter);
            Assert.Equal(expected, Convert.ToHexStringLower(writer.Written));
            Assert.Equal(filter, Read(expected, draft));
        }
    }

    // Draft 22, section "LOCATION FILTER Parameter", with the group and object where each filter starts, and where it ends.
    [Theory]
    [InlineData(nameof(LocationFilterType.None), 0, 0ul, 0ul, false)]
    [InlineData(nameof(LocationFilterType.NextObject), 0, 7ul, 5ul, false)]
    [InlineData(nameof(LocationFilterType.RelativeStart), 0, 8ul, 0ul, false)]
    [InlineData(nameof(LocationFilterType.RelativeStart), 1, 7ul, 0ul, false)]
    [InlineData(nameof(LocationFilterType.RelativeStart), 9, 0ul, 0ul, false)]
    [InlineData(nameof(LocationFilterType.Start), 2, 2ul, 3ul, false)]
    [InlineData(nameof(LocationFilterType.GroupRange), 2, 2ul, 3ul, true)]
    public void Filters_can_count_from_the_largest_object(string type, ulong group, ulong startGroup, ulong startObject, bool hasEnd)
    {
        var filter = new LocationFilter(Enum.Parse<LocationFilterType>(type), new(group, 3), new(9, 0));

        LocationRange range = filter.Resolve(largest: new(7, 4));

        Assert.Equal(new(startGroup, startObject), range.Start);
        Assert.Equal(new(hasEnd ? 9 : ulong.MaxValue, ulong.MaxValue), range.End);
    }

    // Section "Location Filters": an "inclusive range of Locations".
    [Theory]
    [InlineData(2, 2, true, false)]
    [InlineData(2, 3, false, false)]
    [InlineData(3, 0, false, false)]
    [InlineData(4, 5, false, false)]
    [InlineData(4, 6, false, true)]
    [InlineData(5, 0, false, true)]
    public void Both_ends_of_a_range_are_in_it(ulong group, ulong item, bool isTooEarly, bool isTooLate)
    {
        LocationRange range = new LocationFilter(LocationFilterType.Range, new(2, 3), new(4, 5)).Resolve(largest: null);

        Assert.Equal((isTooEarly, isTooLate), (range.StartsAfter(new(group, item)), range.EndsBefore(new(group, item))));
    }

    [Theory]
    [InlineData(nameof(LocationFilterType.NextObject))]
    [InlineData(nameof(LocationFilterType.RelativeStart))]
    public void Without_any_objects_they_count_from_the_start(string type) =>
        Assert.Equal(default, new LocationFilter(Enum.Parse<LocationFilterType>(type)).Resolve(largest: null).Start);

    [Theory]
    [InlineData(22, "06", 0x305)] // No such type.
    [InlineData(18, "0100", 0x305)]
    [InlineData(18, "0105", 0x305)]
    [InlineData(22, "0301" + "00" + "ffffffffffffffffff", 0x400)] // The last group is over 2^64 - 1.
    [InlineData(18, "0c0401" + "00" + "ffffffffffffffffff", 0x400)]
    [InlineData(22, "0201", 0x300)] // Too short.
    [InlineData(18, "0203" + "01", 0x300)]
    [InlineData(18, "020200", 0x300)] // Longer than its fields.
    [InlineData(18, "00", 0x300)]
    public void Breaking_a_rule_closes_the_session(int draft, string bytes, ulong code) =>
        Assert.Equal(code, Assert.Throws<SessionException>(() => Read(bytes, Drafts.Get(draft))).ErrorCode);

    [Fact]
    public void A_filter_that_ends_before_it_starts_is_not_sent() =>
        Assert.Throws<OverflowException>(
            () => MoqtDraft.Draft22.WriteFilter(new MessageWriter(), new(LocationFilterType.GroupRange, new(5, 0), new(0, 0))));

    private static LocationFilter Read(string bytes, MoqtDraft draft)
    {
        var reader = new MessageReader(Convert.FromHexString(bytes));
        return draft.ReadFilter(ref reader);
    }
}
