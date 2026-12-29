using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace MoQT.NET.Quic;

/// <summary>An MsQuic configuration: the drafts one side offers, newest first, and its certificate settings.</summary>
internal sealed unsafe class QuicConfiguration : IDisposable
{
    /// <summary>How many streams of each kind the other side can have open at once.</summary>
    public const ushort MaxPeerStreams = 256;
    private const uint KeepAliveInterval = 10_000; // MsQuic closes a connection after 30 seconds without a packet, and two of these can get lost.
    private const uint ClientFlag = 0x1;
    private const uint NoValidationFlag = 0x4;
    private const uint IndicateCertificateFlag = 0x10;
    private const uint PortableCertificatesFlag = 0x4000; // As DER and PKCS 7, and not in a form of each system.

    private QuicConfiguration(MoqtDraft[] drafts, MsQuic.CredentialConfig credential)
    {
        MsQuic.Load();
        nint handle;
        MsQuic.Settings settings = new()
        {
            IsSet = MsQuic.Settings.KeepAliveIntervalSet | MsQuic.Settings.PeerStreamCountsSet
                | MsQuic.Settings.DatagramReceiveSet | MsQuic.Settings.StreamMultiReceiveSet,
            KeepAliveInterval = KeepAliveInterval,
            PeerBidirectionalStreams = MaxPeerStreams,
            PeerUnidirectionalStreams = MaxPeerStreams,
            Flags = MsQuic.Settings.DatagramReceiveFlag,
            MoreFlags = MsQuic.Settings.StreamMultiReceiveFlag, // Hands over bytes while others count as untaken. MsQuic can only do it since version 2.4.
        };
        fixed (MsQuic.Buffer* alpns = ToAlpns(drafts))
        {
            MsQuic.ThrowIfFailed(
                MsQuic.Api->ConfigurationOpen(MsQuic.Registration, alpns, (uint)drafts.Length, &settings, (uint)sizeof(MsQuic.Settings), null, &handle),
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

    /// <param name="drafts">The drafts to offer.</param>
    /// <param name="checksCertificate">Whether MsQuic checks the server's certificate against the system's, or leaves that to the connection.</param>
    public static QuicConfiguration ForClient(MoqtDraft[] drafts, bool checksCertificate) =>
        new(drafts, new() { Flags = ClientFlag | (checksCertificate ? 0 : NoValidationFlag | IndicateCertificateFlag | PortableCertificatesFlag) });

    /// <param name="drafts">The drafts to accept.</param>
    /// <param name="certificates">The server's certificate with its private key, and any others that the client needs to check it.</param>
    public static QuicConfiguration ForServer(MoqtDraft[] drafts, X509Certificate2Collection certificates)
    {
        if (OperatingSystem.IsWindows())
        {
            return ForServerOnWindows(drafts, certificates[0]);
        }

        byte[] exported = Export(certificates);
        fixed (byte* data = exported)
        {
            MsQuic.Pkcs12 pkcs12 = new() { Data = data, Length = (uint)exported.Length };
            return new(drafts, new() { Type = MsQuic.CredentialType.Pkcs12, Certificate = &pkcs12 });
        }
    }

    public static MsQuic.Buffer[] ToAlpns(MoqtDraft[] drafts) =>
        [.. drafts.OrderByDescending(draft => draft.Number).Select(draft => new MsQuic.Buffer
        {
            Length = (uint)draft.Alpn.Length,
            Data = (byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(draft.Alpn)),
        })];

    /// <summary>The MsQuic of Windows doesn't take PKCS 12. It has Windows do everything with the private key, which can't have that if it's only in memory here.</summary>
    private static QuicConfiguration ForServerOnWindows(MoqtDraft[] drafts, X509Certificate2 certificate)
    {
        try
        {
            return new(drafts, new() { Type = MsQuic.CredentialType.WindowsCertificate, Certificate = (void*)certificate.Handle });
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
