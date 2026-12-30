using System.Text;

namespace MoQT.NET.Tests;

/// <summary>The data of a test has the number of a draft, because it can't hold the draft itself.</summary>
internal static class Drafts
{
    public static MoqtDraft Get(int number) => MoqtDraft.FromAlpn(Encoding.ASCII.GetBytes($"moqt-{number}"))!;
}
