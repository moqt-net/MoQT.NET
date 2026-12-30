using System.Text;

namespace MoQT.NET.Tests;

public class MoqtDraftTests
{
    // Drafts 18, 22 and 23, section "Session establishment": a draft's ALPN is "moqt-" and its number.
    [Theory]
    [InlineData(18, "moqt-18")]
    [InlineData(22, "moqt-22")]
    [InlineData(23, "moqt-23")]
    public void The_name_that_both_sides_agree_on_picks_the_draft(int number, string alpn)
    {
        var draft = MoqtDraft.FromAlpn(Encoding.ASCII.GetBytes(alpn));

        Assert.Equal(number, draft!.Number);
        Assert.Equal(alpn, Encoding.ASCII.GetString(draft.Alpn));
    }

    // Draft 23 is offered first by default, then 22 and 18.
    [Fact]
    public void The_default_drafts_are_23_then_22_then_18() =>
        Assert.Equal([23, 22, 18], new MoqtOptions().Drafts.Select(draft => draft.Number));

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
