using System.Security.Cryptography.X509Certificates;
using System.Text;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public class QuicConfigurationTests
{
    private static readonly MoqtDraft[] s_drafts = [MoqtDraft.Draft18, MoqtDraft.Draft22];

    // Draft 18, section "MOQT URI Scheme", and draft 22, section "Dereferencing a MOQT URI": the client offers its ALPNs in preference order.
    [Fact]
    public unsafe void The_newest_draft_is_offered_first() =>
        Assert.Equal(["moqt-22", "moqt-18"], QuicConfiguration.ToAlpns(s_drafts).Select(alpn => Encoding.ASCII.GetString(alpn.Data, (int)alpn.Length)));

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_server_needs_its_certificates_private_key(bool hasPrivateKey)
    {
        using X509Certificate2 full = TestCertificate.Create();
        using X509Certificate2 certificate = hasPrivateKey ? full : X509CertificateLoader.LoadCertificate(full.RawData);

        Exception? error = Record.Exception(() => QuicConfiguration.ForServer(s_drafts, [certificate]).Dispose());

        Assert.Equal(hasPrivateKey, error is null);
        Assert.True(error is null or QuicException);
    }

    // Windows does the TLS part in another process, so that process needs the key.
    [Fact]
    public void Windows_needs_a_private_key_that_isnt_only_in_memory()
    {
        using X509Certificate2 stored = TestCertificate.Create();
        using X509Certificate2 inMemory = X509CertificateLoader.LoadPkcs12(stored.Export(X509ContentType.Pkcs12), password: null, X509KeyStorageFlags.EphemeralKeySet | X509KeyStorageFlags.Exportable);

        Exception? error = Record.Exception(() => QuicConfiguration.ForServer(s_drafts, [inMemory]).Dispose());

        Assert.Equal(OperatingSystem.IsWindows(), error is QuicException && error.Message.Contains("PFX", StringComparison.Ordinal));
        Assert.Equal(OperatingSystem.IsWindows(), error is not null);
    }
}
