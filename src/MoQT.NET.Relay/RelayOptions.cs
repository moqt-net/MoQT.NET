namespace MoQT.NET.Relay;

/// <summary>How a relay works, if the defaults don't fit.</summary>
public sealed class RelayOptions
{
    /// <summary>
    /// Whether logs have the names of tracks, and the scopes and labels that your rules give. The default is yes.
    /// Tokens, and what is in the objects, are never logged.
    /// </summary>
    public bool LogNames { get; init; } = true;

    /// <summary>Whether logs have the network addresses that sessions come from. They are personal data in many countries, so the default is no.</summary>
    public bool LogAddresses { get; init; }

    /// <summary>
    /// How much of a track can wait for one subscriber, from 1 byte. After that, a live track skips the least important part, and a complete one is ended for
    /// that subscriber. The others don't notice. The default is 8 MiB, which is a few seconds of good video.
    /// </summary>
    public int MaxSubscriberBuffer
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            field = value;
        }
    } = 8 << 20;
}
