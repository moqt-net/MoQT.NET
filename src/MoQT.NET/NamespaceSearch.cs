namespace MoQT.NET;

/// <summary>Drafts 18, 22 and 23, section "Subscribing to Namespaces": hears which namespaces the other side has, until either of them ends that.</summary>
/// <param name="request">The request, which has been accepted.</param>
/// <param name="prefix">What the namespaces start with.</param>
/// <param name="draft">The session's draft.</param>
/// <param name="maxCount">How many there can be at once.</param>
internal sealed class NamespaceSearch(RequestStream request, TrackName prefix, MoqtDraft draft, int maxCount)
{
    public const ulong NamespaceType = 0x8;
    public const ulong NamespaceDoneType = 0xE;

    private readonly HashSet<TrackName> _known = []; // The names of tracks without a name.

    /// <summary>The namespaces that there are now.</summary>
    public IEnumerable<NamespaceChange> Known => _known.Select(name => new NamespaceChange(name.Namespace, IsPublished: true));

    /// <summary>Waits for the next change. Returns null if the other side has ended the list.</summary>
    public async Task<NamespaceChange?> ReadAsync()
    {
        while (await request.ReadAsync().ConfigureAwait(false) is ({ } type, var body))
        {
            (TrackName name, bool isPublished) = Read(type, body.Span);
            if (isPublished ? _known.Add(name) : _known.Remove(name)) // Draft 23, section "NAMESPACE": it comes again if its parameters change.
            {
                return _known.Count <= maxCount
                    ? new(name.Namespace, isPublished)
                    : throw new MoqtException($"The other side has more than {maxCount} namespaces, which {nameof(MoqtOptions)}.{nameof(MoqtOptions.MaxFoundNamespaces)} doesn't allow.");
            }

            if (!isPublished)
            {
                // "If a subscriber receives a NAMESPACE_DONE before the corresponding NAMESPACE, it MUST close the session".
                throw new SessionException(SessionError.UnexpectedMessage, "A namespace was withdrawn that wasn't there.");
            }
        }

        return null;
    }

    public void Cancel() => request.Cancel();

    private (TrackName Name, bool IsPublished) Read(ulong type, ReadOnlySpan<byte> body)
    {
        if (type is not (NamespaceType or NamespaceDoneType))
        {
            throw RequestStream.Unexpected(type);
        }

        var reader = new MessageReader(body);
        var name = TrackName.ReadNamespace(ref reader, prefix);
        if (type == NamespaceType && draft.HasParametersInNamespace)
        {
            MessageParameters.Read(ref reader, draft, ParameterScope.Namespace);
        }

        reader.End();
        return (name, type == NamespaceType);
    }
}
