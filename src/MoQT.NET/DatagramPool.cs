using System.Runtime.InteropServices;
using System.Threading.Channels;

namespace MoQT.NET;

/// <summary>
/// Holds the memory of the datagrams that arrive on a connection, so that it's used again. Each connection has its own pool, so an application
/// that keeps an object's memory for too long can only see another datagram of the same connection there.
/// </summary>
/// <param name="maxCount">How many it holds.</param>
internal sealed class DatagramPool(int maxCount)
{
    private const int PacketSize = 1500; // Longer datagrams are rare, and their memory isn't kept.

    private readonly Channel<byte[]> _free = Channel.CreateBounded<byte[]>(maxCount);

    public ReadOnlyMemory<byte> Copy(ReadOnlySpan<byte> bytes)
    {
        byte[] buffer = bytes.Length <= PacketSize && _free.Reader.TryRead(out byte[]? free) ? free : new byte[Math.Max(bytes.Length, PacketSize)];
        bytes.CopyTo(buffer);
        return buffer.AsMemory(0, bytes.Length);
    }

    /// <param name="datagram">What <see cref="Copy"/> returned, or a part of it. Nobody can use it after this.</param>
    public void Return(ReadOnlyMemory<byte> datagram)
    {
        if (MemoryMarshal.TryGetArray(datagram, out ArraySegment<byte> segment) && segment.Array!.Length == PacketSize)
        {
            _free.Writer.TryWrite(segment.Array);
        }
    }
}
