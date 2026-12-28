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
    public override ReadOnlySpan<ParameterType> ParametersOf(ParameterScope scope) => scope switch
    {
        ParameterScope.Subscribe =>
        [
            ParameterType.ObjectDeliveryTimeout, ParameterType.AuthorizationToken, ParameterType.RendezvousTimeout,
            ParameterType.SubgroupDeliveryTimeout, ParameterType.Forward, ParameterType.SubscriberPriority, ParameterType.LocationFilter,
            ParameterType.GroupOrder, ParameterType.FillParameters, ParameterType.SubgroupFilter, ParameterType.ObjectIdFilter,
            ParameterType.PriorityFilter, ParameterType.ObjectPropertyFilter, ParameterType.NewGroupRequest,
            ParameterType.IncludeProperties,
        ],
        ParameterScope.SubscribeOk or ParameterScope.SubscriptionUpdateOk => [ParameterType.Expires, ParameterType.LargestObject],
        ParameterScope.SubscriptionUpdate =>
        [
            ParameterType.ObjectDeliveryTimeout, ParameterType.AuthorizationToken, ParameterType.SubgroupDeliveryTimeout,
            ParameterType.Forward, ParameterType.SubscriberPriority, ParameterType.LocationFilter, ParameterType.FillParameters,
            ParameterType.SubgroupFilter, ParameterType.ObjectIdFilter, ParameterType.PriorityFilter, ParameterType.ObjectPropertyFilter,
            ParameterType.NewGroupRequest,
        ],
        ParameterScope.Publish =>
        [
            ParameterType.ObjectDeliveryTimeout, ParameterType.AuthorizationToken, ParameterType.SubgroupDeliveryTimeout,
            ParameterType.Expires, ParameterType.LargestObject, ParameterType.Forward, ParameterType.SubscriberPriority,
            ParameterType.LocationFilter, ParameterType.GroupOrder,
        ],
        ParameterScope.PublishOk => [ParameterType.Expires],
        _ => throw new ArgumentOutOfRangeException(nameof(scope)),
    };

    // Section "PUBLISH": the parameters are "the publisher's initial settings for the subscription".
    public override MessageParameters ChooseWishes(MessageParameters offer, MessageParameters answer) => offer;
}
