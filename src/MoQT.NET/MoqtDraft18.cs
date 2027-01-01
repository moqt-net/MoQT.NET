namespace MoQT.NET;

internal sealed class MoqtDraft18() : MoqtDraft(18)
{
    // Section "GOAWAY": the request ID is "Present only when sent on the control stream".
    internal override bool HasRequestIdInGoaway => true;

    // Section "Subscriptions": an endpoint has "at most one subscription to a Track acting as the publisher and at most one acting as a subscriber".
    internal override bool HasOneSubscriptionPerTrack => true;

    // Section "Subscribing to Namespaces": it "can be cancelled by closing the stream with either a FIN or RESET_STREAM".
    // For PUBLISH_NAMESPACE, the draft doesn't say what a FIN means, so this takes it for the same.
    internal override bool EndCancelsNamespaceRequest => true;

    // Section "Message Parameters": the delivery timeouts can be in PUBLISH_OK.
    internal override bool HasWishesInPublishOk => true;

    // Section "Joining Fetches"
    internal override bool HasJoiningFetch => true;

    // Section "FETCH": its own type says whether it names a track, or goes with a subscription.
    internal override bool SkipToName(ulong requestType, ref MessageReader reader) => requestType != (ulong)RequestType.Fetch || reader.ReadNumber() == 1;

    /// <summary>Section "Subscription Filters": the length of the filter, then its type and fields.</summary>
    internal override void WriteFilter(MessageWriter writer, LocationFilter filter)
    {
        var value = new MessageWriter();
        value.WriteNumber((ulong)(filter.Type switch
        {
            LocationFilterType.RelativeStart when filter.Start.Group == 0 => SubscriptionFilterType.NextGroupStart,
            LocationFilterType.NextObject => SubscriptionFilterType.LargestObject,
            LocationFilterType.Start => SubscriptionFilterType.AbsoluteStart,
            LocationFilterType.GroupRange => SubscriptionFilterType.AbsoluteRange,
            _ => throw new NotSupportedException($"{this} has no filter like {filter}."),
        }));
        filter.WriteFields(value);
        writer.WriteBytes(value.Written);
    }

    internal override LocationFilter ReadFilter(ref MessageReader reader)
    {
        var value = new MessageReader(reader.ReadBytes());
        LocationFilter filter = (SubscriptionFilterType)value.ReadNumber() switch
        {
            SubscriptionFilterType.NextGroupStart => new(LocationFilterType.RelativeStart),
            SubscriptionFilterType.LargestObject => new(LocationFilterType.NextObject),
            SubscriptionFilterType.AbsoluteStart => LocationFilter.ReadFields(ref value, LocationFilterType.Start),
            SubscriptionFilterType.AbsoluteRange => LocationFilter.ReadFields(ref value, LocationFilterType.GroupRange),
            var type => throw UnknownFilter((ulong)type),
        };
        return value.IsAtEnd ? filter : throw new SessionException(SessionError.MalformedMessage, "A filter is longer than its fields.");
    }

    // Section "Message Parameters": each parameter names the messages it can be in.
    internal override ReadOnlySpan<ParameterType> ParametersOf(ParameterScope scope) => scope switch
    {
        ParameterScope.Subscribe =>
        [
            ParameterType.ObjectDeliveryTimeout, ParameterType.AuthorizationToken, ParameterType.RendezvousTimeout,
            ParameterType.SubgroupDeliveryTimeout, ParameterType.Forward, ParameterType.SubscriberPriority, ParameterType.LocationFilter,
            ParameterType.GroupOrder, ParameterType.NewGroupRequest,
        ],
        ParameterScope.SubscribeOk or ParameterScope.SubscriptionUpdateOk => [ParameterType.Expires, ParameterType.LargestObject],
        ParameterScope.SubscriptionUpdate =>
        [
            ParameterType.ObjectDeliveryTimeout, ParameterType.AuthorizationToken, ParameterType.SubgroupDeliveryTimeout,
            ParameterType.Forward, ParameterType.SubscriberPriority, ParameterType.LocationFilter, ParameterType.NewGroupRequest,
        ],
        ParameterScope.Publish =>
        [
            ParameterType.AuthorizationToken, ParameterType.Expires, ParameterType.LargestObject, ParameterType.Forward,
        ],
        ParameterScope.PublishOk =>
        [
            ParameterType.ObjectDeliveryTimeout, ParameterType.SubgroupDeliveryTimeout, ParameterType.Expires, ParameterType.Forward,
            ParameterType.SubscriberPriority, ParameterType.LocationFilter, ParameterType.GroupOrder, ParameterType.NewGroupRequest,
        ],
        ParameterScope.Fetch => [ParameterType.AuthorizationToken, ParameterType.FillTimeout, ParameterType.SubscriberPriority, ParameterType.GroupOrder],
        ParameterScope.NamespaceRequest => [ParameterType.AuthorizationToken],
        _ => throw new ArgumentOutOfRangeException(nameof(scope)),
    };

    // Section "Message Parameters": the priority, the filter and the like can be in PUBLISH_OK and not in PUBLISH. FORWARD can be in both.
    internal override MessageParameters ChooseWishes(MessageParameters offer, MessageParameters answer) => answer;
}
