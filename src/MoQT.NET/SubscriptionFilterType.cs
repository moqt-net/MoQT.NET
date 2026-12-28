namespace MoQT.NET;

/// <summary>Draft 18, section "Subscription Filters". Draft 22 has the types in <see cref="LocationFilterType"/>.</summary>
internal enum SubscriptionFilterType : ulong
{
    NextGroupStart = 0x1,
    LargestObject = 0x2,
    AbsoluteStart = 0x3,
    AbsoluteRange = 0x4,
}
