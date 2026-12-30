namespace MoQT.NET;

internal enum ParameterType : byte
{
    ObjectDeliveryTimeout = 0x02,
    AuthorizationToken = 0x03,
    RendezvousTimeout = 0x04,
    SubgroupDeliveryTimeout = 0x06,
    Expires = 0x08,
    LargestObject = 0x09,
    FillTimeout = 0x0A,
    Forward = 0x10,
    Paused = 0x11,
    SubscriberPriority = 0x20,
    LocationFilter = 0x21,
    GroupOrder = 0x22,
    FillParameters = 0x23,
    SubgroupFilter = 0x25,
    ObjectIdFilter = 0x26,
    PriorityFilter = 0x27,
    ObjectPropertyFilter = 0x28,
    NewGroupRequest = 0x32,
    IncludeProperties = 0x35,
    SubscribeTracksId = 0x36,
}
