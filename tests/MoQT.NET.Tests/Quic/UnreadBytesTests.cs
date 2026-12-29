using System.Security.Cryptography;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public class UnreadBytesTests
{
    [Theory]
    [InlineData(1, 10_000)]
    [InlineData(4096, 4096)]
    [InlineData(5000, 3000)]
    [InlineData(20_000, 7)]
    public void Bytes_come_out_in_the_order_they_went_in(int added, int taken)
    {
        byte[] all = RandomNumberGenerator.GetBytes(40_000);
        var unread = new UnreadBytes();
        var result = new List<byte>();
        for (int start = 0; result.Count < all.Length;)
        {
            int count = Math.Min(added, all.Length - start);
            unread.Add(all.AsSpan(start, count));
            start += count;
            byte[] buffer = new byte[taken];
            result.AddRange(buffer[..unread.Take(buffer)]);

            Assert.Equal(start - result.Count, unread.Length);
        }

        Assert.Equal(all, result);
        Assert.Equal(0, unread.Take(new byte[1]));
    }

    [Fact]
    public void After_clearing_there_is_only_what_was_added_since()
    {
        var unread = new UnreadBytes();
        unread.Add(new byte[5000]);
        unread.Take(new byte[10]);
        unread.Clear();
        unread.Add([1, 2]);

        byte[] buffer = new byte[3];
        Assert.Equal(2, unread.Take(buffer));
        Assert.Equal([1, 2, 0], buffer);
    }
}
