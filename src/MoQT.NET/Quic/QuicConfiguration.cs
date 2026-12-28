using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography.X509Certificates;
using System.Text;

namespace MoQT.NET.Quic;

/// <summary>An MsQuic configuration: the drafts one side offers, newest first, and its certificate settings.</summary>
internal sealed unsafe class QuicConfiguration : IDisposable
{
    /// <summary>How many streams of each kind the other side can have open at once.</summary>
    public const ushort MaxPeerStreams = 256;

    private const uint ClientFlag = 0x1;
    private const uint SetCaCertificateFileFlag = 0x100000;
    private const int Pkcs12Credential = 6;

    private QuicConfiguration(MoqtDraft[] drafts, MsQuic.CredentialConfig credential)
    {
        nint handle;
        MsQuic.Settings settings = new()
        {
            IsSet = MsQuic.Settings.PeerStreamCountsSet | MsQuic.Settings.DatagramReceiveSet,
            PeerBidirectionalStreams = MaxPeerStreams,
            PeerUnidirectionalStreams = MaxPeerStreams,
            Flags = MsQuic.Settings.DatagramReceiveFlag,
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
    /// <param name="trustedCertificateFile">A PEM file to trust in place of the system's certificates, or null.</param>
    public static QuicConfiguration ForClient(MoqtDraft[] drafts, string? trustedCertificateFile)
    {
        fixed (byte* file = trustedCertificateFile is null ? null : Encoding.UTF8.GetBytes(trustedCertificateFile + '\0'))
        {
            return new(drafts, new()
            {
                Flags = ClientFlag | (file is null ? 0 : SetCaCertificateFileFlag),
                CaCertificateFile = file,
            });
        }
    }

    public static QuicConfiguration ForServer(MoqtDraft[] drafts, X509Certificate2 certificate)
    {
        byte[] exported = certificate.Export(X509ContentType.Pkcs12);
        fixed (byte* data = exported)
        {
            MsQuic.Pkcs12 pkcs12 = new() { Data = data, Length = (uint)exported.Length };
            return new(drafts, new() { Type = Pkcs12Credential, Certificate = &pkcs12 });
        }
    }

    // The names are literals, which stay at one address for as long as the program runs.
    public static MsQuic.Buffer[] ToAlpns(MoqtDraft[] drafts) =>
        [.. drafts.OrderDescending().Select(draft => new MsQuic.Buffer
        {
            Length = (uint)draft.ToAlpn().Length,
            Data = (byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(draft.ToAlpn())),
        })];

    public void Dispose() => MsQuic.Api->ConfigurationClose(Handle);
}
