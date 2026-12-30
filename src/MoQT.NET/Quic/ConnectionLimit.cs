using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;

namespace MoQT.NET.Quic;

/// <summary>
/// Caps how many clients are connected at once, in total and from one address, for <see cref="MoqtOptions.MaxSessions"/> and
/// <see cref="MoqtOptions.MaxSessionsPerAddress"/>. Null means no limit. A client is counted from when its address is known until the token
/// is disposed of, so a handshake that fails or times out counts too.
/// </summary>
internal sealed class ConnectionLimit(int? maxTotal, int? maxPerAddress)
{
    private readonly Lock _lock = new();
    private readonly Dictionary<(AddressFamily Family, ulong High, ulong Low), int> _perAddress = [];
    private int _total;

    /// <summary>Counts a client at this address if both limits allow it, and returns a token to dispose of when it closes, or null if full.</summary>
    public IDisposable? TryAdd(IPAddress address)
    {
        (AddressFamily, ulong, ulong) key = KeyOf(address);
        lock (_lock)
        {
            // A comparison with a null limit is false, so null means no limit.
            if (_total >= maxTotal || _perAddress.GetValueOrDefault(key) >= maxPerAddress)
            {
                return null;
            }

            _total++;
            _perAddress[key] = _perAddress.GetValueOrDefault(key) + 1;
            return new Token(this, key);
        }
    }

    private void Release((AddressFamily, ulong, ulong) key)
    {
        lock (_lock)
        {
            _total--;
            int here = _perAddress[key] - 1;
            if (here == 0)
            {
                _perAddress.Remove(key);
            }
            else
            {
                _perAddress[key] = here;
            }
        }
    }

    /// <summary>
    /// Reads a client's address from a native sockaddr. On macOS and other BSDs it starts with a length byte and then a one-byte family;
    /// elsewhere the family is the first two bytes. The address itself is at the same offset either way.
    /// </summary>
    internal static IPAddress ReadAddress(ReadOnlySpan<byte> sockaddr, bool hasLengthByte)
    {
        int family = hasLengthByte ? sockaddr[1] : BinaryPrimitives.ReadUInt16LittleEndian(sockaddr);

        return family == 2 // AF_INET; AF_INET6 is a different number on each system, so anything else is an IPv6 address.
            ? new IPAddress(sockaddr.Slice(4, 4))
            : new IPAddress(sockaddr.Slice(8, 16));
    }

    // An IPv6 client counts against its /64, the first eight bytes, so one machine can't get around the limit. An IPv4 client counts as itself.
    private static (AddressFamily Family, ulong High, ulong Low) KeyOf(IPAddress address)
    {
        if (address.IsIPv4MappedToIPv6)
        {
            address = address.MapToIPv4();
        }

        Span<byte> bytes = stackalloc byte[16];
        address.TryWriteBytes(bytes, out int written);
        return written == 4
            ? (AddressFamily.InterNetwork, 0, BinaryPrimitives.ReadUInt32BigEndian(bytes))
            : (AddressFamily.InterNetworkV6, BinaryPrimitives.ReadUInt64BigEndian(bytes), 0);
    }

    private sealed class Token(ConnectionLimit limit, (AddressFamily, ulong, ulong) key) : IDisposable
    {
        private ConnectionLimit? _limit = limit;

        // A connection can be closed more than once, but its slot is freed only the first time.
        public void Dispose() => Interlocked.Exchange(ref _limit, null)?.Release(key);
    }
}
