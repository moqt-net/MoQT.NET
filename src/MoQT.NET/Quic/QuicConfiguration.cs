using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using MoQT.NET.WebTransport;

namespace MoQT.NET.Quic;

/// <summary>An MsQuic configuration: the drafts one side offers, newest first, and its certificate settings.</summary>
internal sealed unsafe class QuicConfiguration : IDisposable
{
    private const uint ClientFlag = 0x1;
    private const uint NoValidationFlag = 0x4;
    private const uint IndicateCertificateFlag = 0x10;
    private const uint PortableCertificatesFlag = 0x4000; // As DER and PKCS 7, and not in a form of each system.

    private QuicConfiguration(MoqtOptions options, MsQuic.CredentialConfig credential)
    {
        MsQuic.Load();
        ThrowIfMissing(options.CongestionControl, MsQuic.GetVersion());
        nint handle;
        MsQuic.Settings settings = new()
        {
            IsSet = MsQuic.Settings.TimeoutsSet | MsQuic.Settings.ConnectionWindowSet | MsQuic.Settings.KeepAliveIntervalSet | MsQuic.Settings.CongestionControlSet | MsQuic.Settings.PeerStreamCountsSet
                | MsQuic.Settings.DatagramReceiveSet | MsQuic.Settings.UnidirectionalStreamWindowSet | MsQuic.Settings.StreamMultiReceiveSet,
            HandshakeIdleTimeout = ToMilliseconds(options.HandshakeTimeout),
            IdleTimeout = ToMilliseconds(options.IdleTimeout),
            ConnectionWindow = (uint)options.MaxUnreadBytes,
            KeepAliveInterval = ToMilliseconds(options.KeepAliveInterval),
            CongestionControl = (ushort)options.CongestionControl, // MsQuic has the same numbers.
            PeerBidirectionalStreams = (ushort)options.MaxInboundBidirectionalStreams,
            PeerUnidirectionalStreams = (ushort)options.MaxInboundUnidirectionalStreams,
            Flags = MsQuic.Settings.DatagramReceiveFlag,
            MoreFlags = MsQuic.Settings.StreamMultiReceiveFlag, // Hands over bytes while others count as untaken. MsQuic can only do it since version 2.4.
            UnidirectionalStreamWindow = (uint)options.StreamWindow,
        };
        MsQuic.Buffer[] names = ToAlpns(options.Drafts, isServer: (credential.Flags & ClientFlag) == 0);
        fixed (MsQuic.Buffer* alpns = names)
        {
            MsQuic.ThrowIfFailed(
                MsQuic.Api->ConfigurationOpen(MsQuic.Registration, alpns, (uint)names.Length, &settings, (uint)sizeof(MsQuic.Settings), null, &handle),
                "Creating a QUIC configuration");
        }

        Handle = handle;
        try
        {
            MsQuic.ThrowIfFailed(MsQuic.Api->ConfigurationLoadCredential(handle, &credential), "Loading the certificate settings");
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public nint Handle { get; }

    /// <summary>Checks the version, because an older MsQuic would go on with Cubic without a word.</summary>
    public static void ThrowIfMissing(CongestionControl congestionControl, Version version)
    {
        if (congestionControl == CongestionControl.Bbr && version < new Version(2, 2))
        {
            throw new QuicException($"BBR needs MsQuic 2.2 or later, and this is version {version}.");
        }
    }

    /// <param name="options">With a certificate to trust, MsQuic leaves the check to the connection.</param>
    public static QuicConfiguration ForClient(MoqtOptions options) =>
        new(options, new() { Flags = ClientFlag | (options.TrustedCertificateFile is null ? 0 : NoValidationFlag | IndicateCertificateFlag | PortableCertificatesFlag) });

    /// <param name="options">The drafts to accept, and the limits of each connection.</param>
    /// <param name="certificates">The server's certificate with its private key, and any others that the client needs to check it.</param>
    public static QuicConfiguration ForServer(MoqtOptions options, X509Certificate2Collection certificates)
    {
        if (OperatingSystem.IsWindows())
        {
            return ForServerOnWindows(options, certificates[0]);
        }

        byte[] exported = Export(certificates);
        fixed (byte* data = exported)
        {
            MsQuic.Pkcs12 pkcs12 = new() { Data = data, Length = (uint)exported.Length };
            return new(options, new() { Type = MsQuic.CredentialType.Pkcs12, Certificate = &pkcs12 });
        }
    }

    /// <summary>The names of the protocols for MsQuic. A server also takes HTTP/3, for browsers.</summary>
    public static MsQuic.Buffer[] ToAlpns(IEnumerable<MoqtDraft> drafts, bool isServer)
    {
        IEnumerable<MsQuic.Buffer> names = drafts.OrderByDescending(draft => draft.Number).Select(draft => ToBuffer(draft.Alpn));
        return isServer ? [.. names, ToBuffer(HttpConnection.Alpn)] : [.. names];

        static MsQuic.Buffer ToBuffer(ReadOnlySpan<byte> name) => new() { Length = (uint)name.Length, Data = (byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(name)) };
    }

    /// <summary>The MsQuic of Windows doesn't take PKCS 12. It has Windows do everything with the private key, which can't have that if it's only in memory here.</summary>
    private static QuicConfiguration ForServerOnWindows(MoqtOptions options, X509Certificate2 certificate)
    {
        try
        {
            return new(options, new() { Type = MsQuic.CredentialType.WindowsCertificate, Certificate = (void*)certificate.Handle });
        }
        catch (QuicException e)
        {
            throw new QuicException("Windows can't use the certificate. Load it with its private key from a PFX file or from the Windows certificate store.", inner: e);
        }
        finally
        {
            GC.KeepAlive(certificate);
        }
    }

    /// <summary>MsQuic takes 0 for no limit.</summary>
    private static uint ToMilliseconds(TimeSpan time) => time == Timeout.InfiniteTimeSpan ? 0 : (uint)time.TotalMilliseconds;

    private static byte[] Export(X509Certificate2Collection certificates)
    {
        try
        {
            return certificates.Export(X509ContentType.Pkcs12)!;
        }
        catch (CryptographicException e)
        {
            throw new QuicException("The certificate's private key can't be exported, and MsQuic needs it.", inner: e);
        }
    }

    public void Dispose() => MsQuic.Api->ConfigurationClose(Handle);
}
