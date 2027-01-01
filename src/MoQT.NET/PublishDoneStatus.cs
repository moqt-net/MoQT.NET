namespace MoQT.NET;

/// <summary>Draft 18, section "PUBLISH_DONE", and draft 22, section "Publish Done Codes": why a publisher ended a subscription.</summary>
internal enum PublishDoneStatus : ulong
{
    InternalError = 0x0,
    TrackEnded = 0x2,
    TooFarBehind = 0x5,
    UpdateFailed = 0x8,
    MalformedTrack = 0x12,
}
