namespace MoQT.NET.Tests;

/// <summary>For what has no event of its own.</summary>
internal static class Wait
{
    private static readonly TimeSpan s_limit = TimeSpan.FromSeconds(30);

    /// <summary>Looks again and again until it's so.</summary>
    public static async Task UntilAsync(Func<bool> condition)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        limit.CancelAfter(s_limit);
        while (!condition())
        {
            await Task.Delay(1, limit.Token);
        }
    }
}
