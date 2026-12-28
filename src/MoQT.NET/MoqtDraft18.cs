namespace MoQT.NET;

internal sealed class MoqtDraft18() : MoqtDraft(18)
{
    // Section "GOAWAY": the request ID is "Present only when sent on the control stream".
    public override bool HasRequestIdInGoaway => true;

    // Section "FETCH": its own type says whether it names a track, or goes with a subscription.
    public override bool SkipToName(ulong requestType, ref MessageReader reader) => requestType != (ulong)RequestType.Fetch || reader.ReadNumber() == 1;

    /// <summary>Section "Subscription Filters": the length of the filter, then its type and fields.</summary>
    public override void WriteFilter(MessageWriter writer, LocationFilter filter)
    {
        var value = new MessageWriter();
        value.WriteNumber(filter.Type switch
        {
            LocationFilterType.RelativeStart when filter.Start.Group == 0 => 1,
            LocationFilterType.NextObject => 2,
            LocationFilterType.Start => 3,
            LocationFilterType.GroupRange => 4,
            _ => throw new NotSupportedException($"{this} has no filter like {filter}."),
        });
        filter.WriteFields(value);
        writer.WriteBytes(value.Written);
    }

    public override LocationFilter ReadFilter(ref MessageReader reader)
    {
        var value = new MessageReader(reader.ReadBytes());
        LocationFilter filter = value.ReadNumber() switch
        {
            1 => new(LocationFilterType.RelativeStart),
            2 => new(LocationFilterType.NextObject),
            3 => LocationFilter.ReadFields(ref value, LocationFilterType.Start),
            4 => LocationFilter.ReadFields(ref value, LocationFilterType.GroupRange),
            var type => throw UnknownFilter(type),
        };
        return value.IsAtEnd ? filter : throw new MoqtException(SessionError.ProtocolViolation, "A filter is longer than its fields.");
    }

    // Section "Message Parameters": each parameter names the messages it can be in.
    public override ReadOnlySpan<byte> ParametersOf(ParameterScope scope) => scope switch
    {
        ParameterScope.Subscribe => [0x02, 0x03, 0x04, 0x06, 0x10, 0x20, 0x21, 0x22, 0x32],
        ParameterScope.SubscribeOk or ParameterScope.SubscriptionUpdateOk => [0x08, 0x09],
        ParameterScope.SubscriptionUpdate => [0x02, 0x03, 0x06, 0x10, 0x20, 0x21, 0x32],
        ParameterScope.Publish => [0x03, 0x08, 0x09, 0x10],
        ParameterScope.PublishOk => [0x02, 0x06, 0x08, 0x10, 0x20, 0x21, 0x22, 0x32],
        _ => throw new ArgumentOutOfRangeException(nameof(scope)),
    };

    // Section "Message Parameters": the priority, the filter and the like can be in PUBLISH_OK and not in PUBLISH. FORWARD can be in both.
    public override MessageParameters ChooseWishes(MessageParameters offer, MessageParameters answer) => answer;
}
