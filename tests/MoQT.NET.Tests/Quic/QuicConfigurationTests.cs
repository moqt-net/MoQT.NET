using System.Security.Cryptography;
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

    [Fact]
    public void A_client_uses_the_systems_certificates_unless_given_others()
    {
        using var configuration = QuicConfiguration.ForClient(s_drafts, trustedCertificateFile: null);

        Assert.NotEqual(0, configuration.Handle);
    }

    [Fact]
    public void A_client_rejects_a_trusted_certificate_file_that_is_missing() =>
        Assert.Throws<QuicException>(() => QuicConfiguration.ForClient(s_drafts, "missing.pem"));

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_server_needs_its_certificates_private_key(bool hasPrivateKey)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256);
        using X509Certificate2 full = request.CreateSelfSigned(DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddDays(1));
        using X509Certificate2 certificate = hasPrivateKey ? full : X509CertificateLoader.LoadCertificate(full.RawData);

        Exception? error = Record.Exception(() => QuicConfiguration.ForServer(s_drafts, certificate).Dispose());

        Assert.Equal(hasPrivateKey, error is null);
        Assert.True(error is null or QuicException);
    }
}
