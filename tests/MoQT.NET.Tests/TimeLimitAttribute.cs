using System.Collections.Concurrent;
using System.Reflection;
using MoQT.NET.Tests;
using Xunit.v3;

[assembly: TimeLimit]

namespace MoQT.NET.Tests;

/// <summary>Cancels a test that takes too long and lets it fail. Otherwise, one that waits for ever would hold up the whole run, and nothing would say which it is.</summary>
[AttributeUsage(AttributeTargets.Assembly)]
internal sealed class TimeLimitAttribute : BeforeAfterTestAttribute
{
    private static readonly TimeSpan s_limit = TimeSpan.FromMinutes(1.5); // The slowest one takes 35 seconds.

    private readonly ConcurrentDictionary<string, CancellationTokenSource> _running = new();

    public override void Before(MethodInfo methodUnderTest, IXunitTest test)
    {
        var limit = new CancellationTokenSource(s_limit);
        limit.Token.Register(TestContext.Current.CancelCurrentTest);
        _running[test.UniqueID] = limit;
    }

    public override void After(MethodInfo methodUnderTest, IXunitTest test)
    {
        if (_running.TryRemove(test.UniqueID, out CancellationTokenSource? limit))
        {
            using (limit)
            {
                Assert.False(limit.IsCancellationRequested, $"The test took longer than {s_limit.TotalSeconds} seconds.");
            }
        }
    }
}
