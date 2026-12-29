using System.Runtime.InteropServices;

namespace MoQT.NET.Tests;

public class DatagramPoolTests
{
    private readonly DatagramPool _pool = new(256);

    // An application can keep an object's memory for too long, and mustn't see what belongs to another connection.
    [Fact]
    public void Each_connection_uses_its_own_memory_again()
    {
        ReadOnlyMemory<byte> first = _pool.Copy([1, 2, 3]);
        Assert.Equal([1, 2, 3], first.ToArray());

        _pool.Return(first[1..]);

        Assert.NotSame(ArrayOf(first), ArrayOf(new DatagramPool(256).Copy([4])));
        Assert.Same(ArrayOf(first), ArrayOf(_pool.Copy([5])));
        Assert.NotSame(ArrayOf(first), ArrayOf(_pool.Copy([6])));
    }

    [Fact]
    public void The_memory_of_a_very_long_datagram_isnt_kept()
    {
        ReadOnlyMemory<byte> jumbo = _pool.Copy(new byte[9000]);
        Assert.Equal(9000, jumbo.Length);

        _pool.Return(jumbo);

        Assert.NotSame(ArrayOf(jumbo), ArrayOf(_pool.Copy([1])));
    }

    private static byte[] ArrayOf(ReadOnlyMemory<byte> memory) =>
        MemoryMarshal.TryGetArray(memory, out ArraySegment<byte> segment) ? segment.Array! : throw new ArgumentException("It has no array.");
}
