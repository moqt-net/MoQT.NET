namespace MoQT.NET;

/// <summary>Why a request failed. Drafts 18, 22 and 23 name more of them in the section "Request Error Codes".</summary>
public enum RequestError : ulong
{
    /// <summary>Something went wrong that has no code of its own.</summary>
    InternalError = 0x0,

    /// <summary>Whoever asked isn't allowed to have the track.</summary>
    Unauthorized = 0x1,

    /// <summary>It took too long to get the track from somewhere else.</summary>
    Timeout = 0x2,

    /// <summary>The other side doesn't know this kind of request.</summary>
    NotSupported = 0x3,

    /// <summary>The session is about to end, so ask in a new one.</summary>
    GoingAway = 0x6,

    /// <summary>The other side has too much to do.</summary>
    ExcessiveLoad = 0x9,

    /// <summary>The other side can't do this now, but might soon. Only draft 23 has this code.</summary>
    Unavailable = 0xA,

    /// <summary>There is no such track.</summary>
    DoesNotExist = 0x10,

    /// <summary>The track has had no objects in the part that the request asks for.</summary>
    InvalidRange = 0x11,

    /// <summary>The track has a subscription already. Only draft 18 has this code.</summary>
    DuplicateSubscription = 0x19,

    /// <summary>The other side doesn't want the track that it was offered.</summary>
    Uninterested = 0x20,

    /// <summary>The session has asked for these namespaces already, or for some of them. Only drafts 18 and 22 have this code.</summary>
    PrefixOverlap = 0x30,

    /// <summary>The request belongs to a subscription that there isn't. Only draft 18 has this code.</summary>
    InvalidJoiningRequest = 0x32,

    /// <summary>The track has a property that the other side would have to know, but doesn't.</summary>
    UnsupportedExtension = 0x33,

    /// <summary>The track is somewhere else.</summary>
    Redirect = 0x34,

    /// <summary>The request asks for a part of the track in a way that the other side can't use. Drafts 22 and 23 have this code.</summary>
    InvalidFilter = 0x36,
}
