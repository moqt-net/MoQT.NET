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

    internal override bool HasErrorDetails => true;

    // Section "Subscribing to Namespaces" no longer has PREFIX_OVERLAP.
    internal override bool ForbidsNamespaceOverlap => false;

    // Section "NAMESPACE"
    internal override bool HasParametersInNamespace => true;

    // Section "Session Termination Codes": draft 23 has an exact code for each of these, in place of PROTOCOL_VIOLATION.
    internal override SessionError ToKnown(SessionError error) => error;

    // Section "PAUSED Parameter": FORWARD becomes PAUSED, with a new key and the opposite meaning.
    internal override ParameterType PauseParameter => ParameterType.Paused;

    // Section "FILL PARAMETERS Parameter": its value is a count of parameters, not a length in bytes.
    internal override bool HasCountedFillParameters => true;

    // Section "Fetch Header"
    internal override bool HasEndsInFetch => true;

    // The same parameters as draft 22, but with PAUSED in place of FORWARD, and FILL_PARAMETERS and SUBSCRIBE_TRACKS_ID allowed in PUBLISH.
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
            ParameterType.LocationFilter, ParameterType.GroupOrder, ParameterType.FillParameters, ParameterType.SubscribeTracksId,
        ],
        ParameterScope.Fill => // Section "FILL PARAMETERS Parameter": the only parameters that can be inside FILL_PARAMETERS.
        [
            ParameterType.FillTimeout, ParameterType.SubscriberPriority, ParameterType.LocationFilter, ParameterType.GroupOrder,
            ParameterType.SubgroupFilter, ParameterType.ObjectIdFilter, ParameterType.PriorityFilter, ParameterType.ObjectPropertyFilter,
        ],
        _ => base.ParametersOf(scope),
    };
}
