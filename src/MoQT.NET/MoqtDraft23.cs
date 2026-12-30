namespace MoQT.NET;

internal sealed class MoqtDraft23 : MoqtDraft22
{
    public MoqtDraft23()
        : base(23)
    {
    }

    // Section "Control Messages": the length of a control message is a variable-length integer.
    internal override bool HasVariableControlMessageLength => true;

    // Section "Track Naming": "Each Track Name MUST contain at least one byte."
    internal override bool ForbidsEmptyTrackName => true;

    // Section "GOAWAY": "Only the receiver of a request can send GOAWAY on its request stream."
    internal override bool ForbidsGoawayToRequestReceiver => true;

    // Section "PAUSED Parameter": FORWARD becomes PAUSED, with a new key and the opposite meaning.
    internal override ParameterType PauseParameter => ParameterType.Paused;

    internal override bool OneMeansPaused => true;

    // The same parameters as draft 22, but with PAUSED in place of FORWARD.
    internal override ReadOnlySpan<ParameterType> ParametersOf(ParameterScope scope) => scope switch
    {
        ParameterScope.Subscribe =>
        [
            ParameterType.ObjectDeliveryTimeout, ParameterType.AuthorizationToken, ParameterType.RendezvousTimeout,
            ParameterType.SubgroupDeliveryTimeout, ParameterType.Paused, ParameterType.SubscriberPriority, ParameterType.LocationFilter,
            ParameterType.GroupOrder, ParameterType.FillParameters, ParameterType.SubgroupFilter, ParameterType.ObjectIdFilter,
            ParameterType.PriorityFilter, ParameterType.ObjectPropertyFilter, ParameterType.NewGroupRequest,
            ParameterType.IncludeProperties,
        ],
        ParameterScope.SubscriptionUpdate =>
        [
            ParameterType.ObjectDeliveryTimeout, ParameterType.AuthorizationToken, ParameterType.SubgroupDeliveryTimeout,
            ParameterType.Paused, ParameterType.SubscriberPriority, ParameterType.LocationFilter, ParameterType.FillParameters,
            ParameterType.SubgroupFilter, ParameterType.ObjectIdFilter, ParameterType.PriorityFilter, ParameterType.ObjectPropertyFilter,
            ParameterType.NewGroupRequest,
        ],
        ParameterScope.Publish =>
        [
            ParameterType.ObjectDeliveryTimeout, ParameterType.AuthorizationToken, ParameterType.SubgroupDeliveryTimeout,
            ParameterType.Expires, ParameterType.LargestObject, ParameterType.Paused, ParameterType.SubscriberPriority,
            ParameterType.LocationFilter, ParameterType.GroupOrder,
        ],
        _ => base.ParametersOf(scope),
    };
}
