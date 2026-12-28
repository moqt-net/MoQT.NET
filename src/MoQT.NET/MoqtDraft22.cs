namespace MoQT.NET;

internal sealed class MoqtDraft22() : MoqtDraft(22)
{
    // Section "Delivery Timeouts and Data Reliability"
    public override bool HasTimeoutsOnObjects => true;

    /// <summary>Section "LOCATION FILTER Parameter": the filter's type, then its fields.</summary>
    public override void WriteFilter(MessageWriter writer, LocationFilter filter)
    {
        writer.WriteNumber((ulong)filter.Type);
        if (filter.Type == LocationFilterType.RelativeStart)
        {
            writer.WriteNumber(filter.Start.Group);
        }

        filter.WriteFields(writer);
    }

    public override LocationFilter ReadFilter(ref MessageReader reader)
    {
        ulong number = reader.ReadNumber();
        var type = (LocationFilterType)number;
        return type switch
        {
            LocationFilterType.RelativeStart => new(type, new(reader.ReadNumber(), 0)),
            <= LocationFilterType.NextObject => LocationFilter.ReadFields(ref reader, type),
            _ => throw UnknownFilter(number),
        };
    }

    // Sections "SUBSCRIBE", "SUBSCRIBE_OK", "PUBLISH" and "REQUEST_OK".
    public override ReadOnlySpan<byte> ParametersOf(ParameterScope scope) => scope switch
    {
        ParameterScope.Subscribe => [0x02, 0x03, 0x04, 0x06, 0x10, 0x20, 0x21, 0x22, 0x23, 0x25, 0x26, 0x27, 0x28, 0x32, 0x35],
        ParameterScope.SubscribeOk or ParameterScope.SubscriptionUpdateOk => [0x08, 0x09],
        ParameterScope.SubscriptionUpdate => [0x02, 0x03, 0x06, 0x10, 0x20, 0x21, 0x23, 0x25, 0x26, 0x27, 0x28, 0x32],
        ParameterScope.Publish => [0x02, 0x03, 0x06, 0x08, 0x09, 0x10, 0x20, 0x21, 0x22],
        ParameterScope.PublishOk => [0x08],
        _ => throw new ArgumentOutOfRangeException(nameof(scope)),
    };

    // Section "PUBLISH": the parameters are "the publisher's initial settings for the subscription".
    public override MessageParameters ChooseWishes(MessageParameters offer, MessageParameters answer) => offer;
}
