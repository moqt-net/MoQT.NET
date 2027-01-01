namespace MoQT.NET.Relay;

/// <summary>What a session can do at a relay. Without <see cref="Publish"/> and <see cref="Subscribe"/>, that's nothing.</summary>
/// <param name="scope">
/// Sessions only meet others with the same scope, for example those in one room. The same track name in two scopes means two tracks.
/// Clients don't hear of it.
/// </param>
public sealed class RelayPass(string scope)
{
    private readonly TrackName[] _publish = [];
    private readonly TrackName[] _subscribe = [];

    /// <summary>Which sessions this one can meet.</summary>
    public string Scope { get; } = scope ?? throw new ArgumentNullException(nameof(scope));

    /// <summary>What to call the session in logs, like the name of a user.</summary>
    public string? Label { get; init; }

    /// <summary>
    /// The namespaces that the session can publish tracks in, also below them: <c>[["room", "anna"]]</c> allows a track in ["room", "anna", "camera"].
    /// A namespace without fields is all of them, so <c>[[]]</c> allows everything.
    /// </summary>
    public IReadOnlyList<string[]> Publish
    {
        get;
        init => (field, _publish) = (value, ToPrefixes(value));
    } = [];

    /// <summary>The namespaces that the session can subscribe to tracks in, in the same way.</summary>
    public IReadOnlyList<string[]> Subscribe
    {
        get;
        init => (field, _subscribe) = (value, ToPrefixes(value));
    } = [];

    internal bool CanPublish(TrackName track) => Array.Exists(_publish, track.IsIn);

    internal bool CanSubscribe(TrackName track) => Array.Exists(_subscribe, track.IsIn);

    /// <summary>Whether it can subscribe to any track in a namespace.</summary>
    internal bool CanSee(TrackName name) => Array.Exists(_subscribe, allowed => name.IsIn(allowed) || allowed.IsIn(name));

    private static TrackName[] ToPrefixes(IReadOnlyList<string[]> namespaces)
    {
        ArgumentNullException.ThrowIfNull(namespaces);
        return [.. namespaces.Select(fields => new TrackName(fields, ""))];
    }
}
