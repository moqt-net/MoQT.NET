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
        var draft = MoqtDraft.FromAlpn(Encoding.ASCII.GetBytes(alpn));

        Assert.Equal(number, draft!.Number);
        Assert.Equal(alpn, Encoding.ASCII.GetString(draft.Alpn));
    }

    [Fact]
    public void Looking_up_the_parameters_of_a_message_allocates_nothing()
    {
        Assert.True(CountAll() > 0);
        long before = GC.GetAllocatedBytesForCurrentThread();

        for (int i = 0; i < 1000; i++)
        {
            CountAll();
        }

        Allocations.AssertNoneSince(before);

        static int CountAll()
        {
            int count = 0;
            for (ParameterScope scope = ParameterScope.Subscribe; scope <= ParameterScope.SubscriptionUpdateOk; scope++)
            {
                count += MoqtDraft.Draft18.ParametersOf(scope).Length + MoqtDraft.Draft22.ParametersOf(scope).Length;
            }

            return count;
        }
    }
}
