using System.Text;

namespace MoQT.NET.Tests;

public class MoqtDraftTests
{
    // Drafts 18 and 22, section "Session establishment": a draft's ALPN is "moqt-" and its number.
    [Theory]
    [InlineData(18, "moqt-18")]
    [InlineData(22, "moqt-22")]
    public void The_name_that_both_sides_agree_on_picks_the_draft(int number, string alpn)
    {
        MoqtDraft draft = MoqtDraft.FromAlpn(Encoding.ASCII.GetBytes(alpn));

        Assert.Equal(number, draft.Number);
        Assert.Equal(alpn, Encoding.ASCII.GetString(draft.Alpn));
    }
}
