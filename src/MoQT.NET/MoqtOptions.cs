namespace MoQT.NET;

/// <summary>How to connect.</summary>
public sealed class MoqtOptions
{
    /// <summary>The drafts to offer. Both sides use the newest one that they share.</summary>
    public IReadOnlyList<MoqtDraft> Drafts { get; init; } = [MoqtDraft.Draft22, MoqtDraft.Draft18];

    /// <summary>A PEM file with a certificate to trust in place of the system's, as for a server of your own while testing.</summary>
    public string? TrustedCertificateFile { get; init; }
}
