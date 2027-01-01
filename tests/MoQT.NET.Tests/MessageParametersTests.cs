namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Message Parameters", and in draft 22 "Control Message Parameters".
public class MessageParametersTests
{
    [Fact]
    public void Parameters_are_written_in_order_of_their_type_after_their_number()
    {
        var parameters = new MessageParameters
        {
            SubscriberPriority = 200,
            Forward = false,
            ObjectDeliveryTimeout = 300,
            GroupOrder = GroupOrder.Descending,
            Filter = new(LocationFilterType.NextObject),
        };

        Assert.Equal("05" + "02812c" + "0e00" + "10c8" + "0105" + "0102", Write(parameters, MoqtDraft.Draft22));
        Assert.Equal("05" + "02812c" + "0e00" + "10c8" + "010102" + "0102", Write(parameters, MoqtDraft.Draft18));
        MessageParameters read = Read("05" + "02812c" + "0e00" + "10c8" + "0105" + "0102");
        Assert.Equal(200, read.SubscriberPriority!.Value);
        Assert.False(read.Forward);
        Assert.Equal(300ul, read.ObjectDeliveryTimeout);
        Assert.Equal(GroupOrder.Descending, read.GroupOrder);
        Assert.Equal(LocationFilterType.NextObject, read.Filter!.Value.Type);
        Assert.Null(read.Expires);
    }

    [Fact]
    public void The_answer_to_a_subscribe_has_an_expiry_and_the_largest_object()
    {
        var parameters = new MessageParameters { LargestObject = new(300, 4), Expires = 5 };

        Assert.Equal("02" + "0805" + "01812c04", Write(parameters, MoqtDraft.Draft22, ParameterScope.SubscribeOk));
        MessageParameters read = Read("02" + "0805" + "01812c04", scope: ParameterScope.SubscribeOk);
        Assert.Equal(new Location(300, 4), read.LargestObject);
        Assert.Equal(5ul, read.Expires);
    }

    // Sections "Authorization Token Compression" and "Range Filters": tokens and range filters "MAY" be there more than once.
    [Theory]
    [InlineData("03" + "03020300" + "0001ff" + "0101")]
    [InlineData("05" + "2503000005" + "0003010709" + "0103000005" + "0103000005" + "010400020105")]
    public void Tokens_and_range_filters_can_be_there_twice(string bytes) =>
        Assert.Equal(bytes, Write(Read(bytes), MoqtDraft.Draft22));

    [Theory]
    [InlineData("01" + "0100")] // An unknown type.
    [InlineData("02" + "0201" + "0001")] // Twice the same type.
    [InlineData("01" + "0801")] // EXPIRES can't be in SUBSCRIBE.
    [InlineData("01" + "1002")] // FORWARD is 0 or 1.
    [InlineData("01" + "2200")] // GROUP_ORDER is 1 or 2.
    [InlineData("01" + "2203")]
    [InlineData("01" + "3502")] // INCLUDE_PROPERTIES is 0 or 1.
    [InlineData("02" + "0201", 0x300)] // One less than it says.
    [InlineData("01" + "20", 0x300)] // No value.
    [InlineData("02" + "0201" + "ffffffffffffffffff" + "00", 0x400)] // A type over 2^64 - 1.
    public void Breaking_a_rule_closes_the_session(string bytes, ulong code = 0x305) =>
        Assert.Equal(code, Assert.Throws<SessionException>(() => Read(bytes)).ErrorCode);

    // Draft 18 has fewer parameters, and puts others in the answer to a PUBLISH.
    [Theory]
    [InlineData("01" + "3501", nameof(ParameterScope.Subscribe), false, true)]
    [InlineData("01" + "2001", nameof(ParameterScope.PublishOk), true, false)]
    [InlineData("01" + "2001", nameof(ParameterScope.Publish), false, true)]
    [InlineData("01" + "0901" + "02", nameof(ParameterScope.Publish), true, true)]
    public void Each_draft_says_which_messages_a_parameter_can_be_in(string bytes, string scope, bool in18, bool in22)
    {
        Assert.Equal(in18, Record.Exception(() => Read(bytes, MoqtDraft.Draft18, Enum.Parse<ParameterScope>(scope))) is null);
        Assert.Equal(in22, Record.Exception(() => Read(bytes, MoqtDraft.Draft22, Enum.Parse<ParameterScope>(scope))) is null);
    }

    // Draft 23, section "PAUSED Parameter": FORWARD (0x10) becomes PAUSED (0x11), where 1 means paused instead of forwarding.
    [Theory]
    [InlineData(false, "1101", "1000")] // A paused subscription.
    [InlineData(true, "1100", "1001")] // A forwarding one.
    public void Draft_23_writes_a_pause_as_the_paused_parameter(bool forward, string on23, string on22)
    {
        var parameters = new MessageParameters { Forward = forward };

        Assert.Equal("01" + on23, Write(parameters, Drafts.Get(23)));
        Assert.Equal("01" + on22, Write(parameters, MoqtDraft.Draft22));
        Assert.Equal(forward, Read("01" + on23, Drafts.Get(23)).Forward);
        Assert.Equal(forward, Read("01" + on22, MoqtDraft.Draft22).Forward);
    }

    [Theory]
    [InlineData("01" + "1001", 23)] // FORWARD can't be in a draft 23 message.
    [InlineData("01" + "1101", 22)] // PAUSED can't be in a draft 22 message.
    [InlineData("01" + "1102", 23)] // PAUSED is 0 or 1.
    public void A_pause_in_the_wrong_draft_or_out_of_range_closes_the_session(string bytes, int draft) =>
        Assert.Equal(0x305ul, Assert.Throws<SessionException>(() => Read(bytes, Drafts.Get(draft))).ErrorCode);

    // Section "FILL PARAMETERS Parameter": parameters in a scope of their own. Draft 23 says how many there are, and draft 22 how many bytes they have,
    // "encoded as if they were Parameters for a separate message". Some send a count there too, because messages have one.
    [Theory]
    [InlineData("05", 22)]
    [InlineData("06" + "02", 22)]
    [InlineData("02", 23)]
    public void A_fill_has_parameters_of_its_own(string length, int draft)
    {
        MessageParameters read = Read("03" + "2009" + "03" + length + "2005" + "010101" + "0f07", Drafts.Get(draft));

        Assert.Equal(((byte?)9, (LocationFilter?)null), (read.SubscriberPriority, read.Filter));
        Assert.Equal(((byte?)5, new LocationFilter(LocationFilterType.RelativeStart, new(1, 0))), (read.Fill?.SubscriberPriority, read.Fill?.Filter));
    }

    // Draft 22 doesn't say clearly whether there's a count after the length, but other libraries send it.
    [Theory]
    [InlineData("02" + "2105" + "02" + "04" + "01" + "210101", 22)]
    [InlineData("02" + "2105" + "02" + "01" + "210101", 23)]
    public void A_fill_is_written_with_its_count(string expected, int draft)
    {
        var parameters = new MessageParameters
        {
            Filter = new(LocationFilterType.NextObject),
            Fill = new() { Filter = new(LocationFilterType.RelativeStart, new(1, 0)) },
        };

        Assert.Equal(expected, Write(parameters, Drafts.Get(draft)));
    }

    [Theory]
    [InlineData("01" + "23" + "00", 22)]
    [InlineData("01" + "23" + "01" + "00", 22)]
    [InlineData("01" + "23" + "00", 23)]
    public void A_fill_can_have_no_parameters(string bytes, int draft) => Assert.NotNull(Read(bytes, Drafts.Get(draft)).Fill);

    // "An endpoint that receives a parameter inside FILL_PARAMETERS that is not listed above MUST close the session", and FORWARD (0x10) and PAUSED (0x11) aren't.
    [Theory]
    [InlineData("01" + "23" + "02" + "1001", 22)]
    [InlineData("01" + "23" + "03" + "01" + "1001", 22)]
    [InlineData("01" + "23" + "01" + "1101", 23)]
    public void A_fill_cant_have_other_parameters(string bytes, int draft) =>
        Assert.Equal(SessionError.InvalidParameter, Assert.Throws<SessionException>(() => Read(bytes, Drafts.Get(draft))).Error);

    [Fact]
    public void A_fill_has_as_many_parameters_as_it_says() => Assert.Throws<SessionException>(() => Read("01" + "23" + "05" + "01" + "2005" + "0201"));

    // Section "Range Filters": they "are only allowed if the setup option MAX_FILTER_RANGES is non-zero", and we don't send it.
    [Fact]
    public void A_fill_cant_have_range_filters()
    {
        MessageParameters read = Read("01" + "23" + "05" + "2503000005");

        Assert.Equal(RequestError.InvalidFilter, Assert.Throws<RequestException>(read.ThrowIfUnsupported).Error);
    }

    // Draft 23, section "PUBLISH": FILL_PARAMETERS and SUBSCRIBE_TRACKS_ID can be in a PUBLISH, where draft 22 doesn't allow them.
    [Theory]
    [InlineData("01" + "3600", false, true)] // SUBSCRIBE_TRACKS_ID.
    [InlineData("01" + "2300", false, true)] // An empty FILL_PARAMETERS (no inner parameters).
    public void Draft_23_allows_more_parameters_in_a_publish(string bytes, bool in22, bool in23)
    {
        Assert.Equal(in22, Record.Exception(() => Read(bytes, MoqtDraft.Draft22, ParameterScope.Publish)) is null);
        Assert.Equal(in23, Record.Exception(() => Read(bytes, Drafts.Get(23), ParameterScope.Publish)) is null);
    }

    private static string Write(
        MessageParameters parameters, MoqtDraft draft, ParameterScope scope = ParameterScope.Subscribe)
    {
        var writer = new MessageWriter();
        writer.Begin(0);
        parameters.Write(writer, draft, scope);
        return Convert.ToHexStringLower(writer.Written[3..]);
    }

    private static MessageParameters Read(
        string bytes, MoqtDraft? draft = null, ParameterScope scope = ParameterScope.Subscribe)
    {
        var reader = new MessageReader(Convert.FromHexString(bytes));
        var parameters = MessageParameters.Read(ref reader, draft ?? MoqtDraft.Draft22, scope);
        Assert.True(reader.IsAtEnd);
        return parameters;
    }
}
