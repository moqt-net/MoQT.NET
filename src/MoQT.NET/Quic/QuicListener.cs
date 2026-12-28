using System.Buffers.Binary;
using System.Net;
using System.Runtime.InteropServices;
using System.Security.Cryptography.X509Certificates;

namespace MoQT.NET.Quic;

/// <summary>Listens for QUIC connections.</summary>
internal sealed unsafe class QuicListener : IDisposable
{
    private readonly QuicConfiguration _configuration;
    private readonly nint _handle;

    /// <param name="address">Where to listen. Port 0 picks a free one, and the IPv6 "any" address takes IPv4 too.</param>
    /// <param name="drafts">The drafts to accept.</param>
    /// <param name="certificate">The server's certificate, with its private key.</param>
    public QuicListener(IPEndPoint address, MoqtDraft[] drafts, X509Certificate2 certificate)
    {
        _configuration = QuicConfiguration.ForServer(drafts, certificate);
        try
        {
            nint handle;
            MsQuic.ThrowIfFailed(MsQuic.Api->ListenerOpen(MsQuic.Registration, &OnEvent, 0, &handle), "Opening a QUIC listener");
            _handle = handle;
            Port = Start(address, drafts);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public ushort Port { get; }

    public void Dispose()
    {
        if (_handle != 0)
        {
            MsQuic.Api->ListenerClose(_handle); // Waits until no event is still running.
        }

        _configuration.Dispose();
    }

    // Connections are refused, with any failure status, until there's something to hand them to.
    [UnmanagedCallersOnly]
    private static int OnEvent(nint listener, nint context, void* e) => OperatingSystem.IsWindows() ? -1 : 1;

    private ushort Start(IPEndPoint address, MoqtDraft[] drafts)
    {
        // MsQuic always reads a whole QUIC_ADDR, which is longer than an IPv4 socket address.
        byte* local = stackalloc byte[MsQuic.AddressSize];
        address.Serialize().Buffer.Span.CopyTo(new Span<byte>(local, MsQuic.AddressSize));
        if (address.Address.Equals(IPAddress.IPv6Any))
        {
            // MsQuic takes IPv4 clients too only when the address family, the first two bytes, is unspecified.
            local[0] = local[1] = 0;
        }

        fixed (MsQuic.Buffer* alpns = QuicConfiguration.ToAlpns(drafts))
        {
            MsQuic.ThrowIfFailed(MsQuic.Api->ListenerStart(_handle, alpns, (uint)drafts.Length, local), "Listening for QUIC");
        }

        // Read the port back, since MsQuic may have picked it. In a socket address it always follows the family.
        uint length = MsQuic.AddressSize;
        MsQuic.ThrowIfFailed(MsQuic.Api->GetParam(_handle, MsQuic.ListenerLocalAddress, &length, local), "Reading the QUIC port");
        return BinaryPrimitives.ReadUInt16BigEndian(new ReadOnlySpan<byte>(local + 2, sizeof(ushort)));
    }
}
