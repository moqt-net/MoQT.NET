namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Session initialization": a request's stream starts with one of these.</summary>
internal enum RequestType : ulong
{
    Subscribe = 0x3,
    PublishNamespace = 0x6,
    TrackStatus = 0xD,
    Fetch = 0x16,
    Publish = 0x1D,
    SubscribeNamespace = 0x50,
    SubscribeTracks = 0x51,
}
