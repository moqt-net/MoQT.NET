namespace MoQT.NET;

/// <summary>The drafts of draft-ietf-moq-transport that this library speaks.</summary>
internal enum MoqtDraft
{
    Draft18 = 18,
    Draft22 = 22,
}

internal static class MoqtDraftExtensions
{
    /// <summary>The name that both sides use to agree on a draft while connecting.</summary>
    public static ReadOnlySpan<byte> ToAlpn(this MoqtDraft draft) => draft switch
    {
        MoqtDraft.Draft18 => "moqt-18"u8,
        MoqtDraft.Draft22 => "moqt-22"u8,
        _ => throw new ArgumentOutOfRangeException(nameof(draft)),
    };
}
