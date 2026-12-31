namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "MOQT Properties": the properties of tracks and objects that this library uses.</summary>
internal enum PropertyType : ulong
{
    ObjectDeliveryTimeout = 0x02,
    SubgroupDeliveryTimeout = 0x06,
    DefaultPublisherPriority = 0x0E,
    DefaultPublisherGroupOrder = 0x22,
}
