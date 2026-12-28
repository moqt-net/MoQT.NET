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
    public static string ToAlpn(this MoqtDraft draft) => $"moqt-{(int)draft}";
}
