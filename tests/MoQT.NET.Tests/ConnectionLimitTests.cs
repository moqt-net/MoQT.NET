using System.Net;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

public class ConnectionLimitTests
{
    private static readonly IPAddress s_a = IPAddress.Parse("203.0.113.5");
    private static readonly IPAddress s_b = IPAddress.Parse("198.51.100.9");

    [Fact]
    public void No_limit_lets_any_number_connect()
    {
        var limit = new ConnectionLimit(null, null);

        for (int i = 0; i < 1000; i++)
        {
            Assert.NotNull(limit.TryAdd(s_a));
        }
    }

    [Fact]
    public void The_total_is_capped_and_a_close_makes_room()
    {
        var limit = new ConnectionLimit(2, null);
        IDisposable first = Assert.IsAssignableFrom<IDisposable>(limit.TryAdd(s_a));
        Assert.NotNull(limit.TryAdd(s_b));
        Assert.Null(limit.TryAdd(s_a)); // One over the total.

        first.Dispose();

        Assert.NotNull(limit.TryAdd(s_a)); // A place came free.
    }

    [Fact]
    public void The_limit_per_address_counts_each_address_on_its_own()
    {
        var limit = new ConnectionLimit(null, 1);

        Assert.NotNull(limit.TryAdd(s_a));
        Assert.Null(limit.TryAdd(s_a)); // A's second is over its own limit.
        Assert.NotNull(limit.TryAdd(s_b)); // B is counted apart from A.
    }

    [Fact]
    public void A_place_is_freed_only_once_however_often_it_closes()
    {
        var limit = new ConnectionLimit(1, null);
        IDisposable one = Assert.IsAssignableFrom<IDisposable>(limit.TryAdd(s_a));

        one.Dispose();
        one.Dispose(); // The second close does nothing.

        Assert.NotNull(limit.TryAdd(s_a));
        Assert.Null(limit.TryAdd(s_a)); // There is still only one place.
    }

    // An IPv6 client counts against its /64, so addresses that share one share the limit, while a different /64 is counted apart.
    [Theory]
    [InlineData("2001:db8:0:1::1", "2001:db8:0:1:ffff:ffff:ffff:9", true)]
    [InlineData("2001:db8:0:1::1", "2001:db8:0:2::1", false)]
    public void An_ipv6_client_counts_against_its_64(string first, string second, bool shared)
    {
        var limit = new ConnectionLimit(null, 1);

        Assert.NotNull(limit.TryAdd(IPAddress.Parse(first)));

        Assert.Equal(shared, limit.TryAdd(IPAddress.Parse(second)) is null);
    }

    [Fact]
    public void Many_arriving_at_once_never_pass_the_limit()
    {
        var limit = new ConnectionLimit(50, null);
        int allowed = 0;

        Parallel.For(0, 200, _ =>
        {
            if (limit.TryAdd(s_a) is not null)
            {
                Interlocked.Increment(ref allowed);
            }
        });

        Assert.Equal(50, allowed);
    }
}
