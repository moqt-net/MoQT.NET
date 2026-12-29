namespace MoQT.NET;

/// <summary>How to connect to a server, or how to accept clients.</summary>
public sealed class MoqtOptions
{
    /// <summary>The drafts that this side knows. Both sides use the newest one that they share.</summary>
    public IReadOnlyList<MoqtDraft> Drafts { get; init; } = [MoqtDraft.Draft22, MoqtDraft.Draft18];

    /// <summary>
    /// Whether the other side can offer tracks, which <see cref="MoqtSession.ReadOffersAsync"/> returns then. Without this, they're all rejected,
    /// so that nobody waits for an answer from an application that doesn't read them.
    /// </summary>
    public bool AcceptsOffers { get; init; }

    /// <summary>A PEM file with a certificate to trust in place of the system's, as for a server of your own while testing. Only for connecting.</summary>
    public string? TrustedCertificateFile { get; init; }
}
