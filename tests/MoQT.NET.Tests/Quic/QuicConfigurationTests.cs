using System.Security.Cryptography.X509Certificates;
using System.Text;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public class QuicConfigurationTests
{
    private static readonly MoqtOptions s_options = new() { Drafts = [MoqtDraft.Draft18, MoqtDraft.Draft22] };

    // Draft 18, section "MOQT URI Scheme", and draft 22, section "Dereferencing a MOQT URI": the client offers its ALPNs in preference order.
    // RFC 9114, section 3.1: "h3" is the ALPN of HTTP/3, which browsers offer.
    [Theory]
    [InlineData(false, "moqt-22 moqt-18")]
    [InlineData(true, "moqt-22 moqt-18 h3")]
    public unsafe void The_newest_draft_is_offered_first(bool isServer, string expected) =>
        Assert.Equal(expected.Split(' '), QuicConfiguration.ToAlpns(s_options.Drafts, isServer).Select(alpn => Encoding.ASCII.GetString(alpn.Data, (int)alpn.Length)));

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_server_needs_its_certificates_private_key(bool hasPrivateKey)
    {
        using X509Certificate2 full = TestCertificate.Create();
        using X509Certificate2 certificate = hasPrivateKey ? full : X509CertificateLoader.LoadCertificate(full.RawData);

        Exception? error = Record.Exception(() => QuicConfiguration.ForServer(s_options, [certificate]).Dispose());

        Assert.Equal(hasPrivateKey, error is null);
        Assert.True(error is null or QuicException);
    }

    [Fact]
    public void Defaults_and_other_settings_reach_MsQuic()
    {
        MsQuic.Settings defaults = Read(new());
        Assert.Equal((10_000ul, 30_000ul, 10_000u), (defaults.HandshakeIdleTimeout, defaults.IdleTimeout, defaults.KeepAliveInterval));
        Assert.Equal((256, 256, 16u << 20), (defaults.PeerBidirectionalStreams, defaults.PeerUnidirectionalStreams, defaults.ConnectionWindow));
        Assert.Equal((256u << 10, (ushort)CongestionControl.Cubic), (defaults.UnidirectionalStreamWindow, defaults.CongestionControl));

        MsQuic.Settings others = Read(new()
        {
            HandshakeTimeout = TimeSpan.FromSeconds(20),
            IdleTimeout = TimeSpan.FromDays(24),
            KeepAliveInterval = TimeSpan.FromMilliseconds(1),
            MaxInboundBidirectionalStreams = 1,
            MaxInboundUnidirectionalStreams = 65_535,
            MaxUnreadBytes = int.MaxValue,
            StreamWindow = 4 << 10,
            CongestionControl = CongestionControl.Bbr,
        });
        Assert.Equal((20_000ul, 2_073_600_000ul, 1u), (others.HandshakeIdleTimeout, others.IdleTimeout, others.KeepAliveInterval));
        Assert.Equal((1, 65_535, (uint)int.MaxValue), (others.PeerBidirectionalStreams, others.PeerUnidirectionalStreams, others.ConnectionWindow));
        Assert.Equal((4u << 10, (ushort)CongestionControl.Bbr), (others.UnidirectionalStreamWindow, others.CongestionControl));

        TimeSpan none = Timeout.InfiniteTimeSpan;
        MsQuic.Settings unlimited = Read(new() { HandshakeTimeout = none, IdleTimeout = none, KeepAliveInterval = none });
        Assert.Equal((0ul, 0ul, 0u), (unlimited.HandshakeIdleTimeout, unlimited.IdleTimeout, unlimited.KeepAliveInterval)); // Which is how MsQuic says it.
    }

    // Without a word, an older MsQuic would go on with Cubic.
    [Theory]
    [InlineData("2.1.8", CongestionControl.Bbr, false)]
    [InlineData("2.2.0", CongestionControl.Bbr, true)]
    [InlineData("2.0.0", CongestionControl.Cubic, true)]
    public void Bbr_needs_a_version_of_MsQuic_that_has_it(string version, CongestionControl congestionControl, bool hasIt)
    {
        Exception? error = Record.Exception(() => QuicConfiguration.ThrowIfMissing(congestionControl, Version.Parse(version)));

        Assert.Equal(hasIt, error is null);
        Assert.True(hasIt || (error is QuicException && error.Message.Contains(version, StringComparison.Ordinal)));
    }

    // Windows does the TLS part in another process, so that process needs the key.
    [Fact]
    public void Windows_needs_a_private_key_that_isnt_only_in_memory()
    {
        using X509Certificate2 stored = TestCertificate.Create();
        using X509Certificate2 inMemory = X509CertificateLoader.LoadPkcs12(stored.Export(X509ContentType.Pkcs12), password: null, X509KeyStorageFlags.EphemeralKeySet | X509KeyStorageFlags.Exportable);

        Exception? error = Record.Exception(() => QuicConfiguration.ForServer(s_options, [inMemory]).Dispose());

        Assert.Equal(OperatingSystem.IsWindows(), error is QuicException && error.Message.Contains("PFX", StringComparison.Ordinal));
        Assert.Equal(OperatingSystem.IsWindows(), error is not null);
    }

    private static unsafe MsQuic.Settings Read(MoqtOptions options)
    {
        const uint ConfigurationSettings = 0x03000000;
        using var configuration = QuicConfiguration.ForClient(options);
        MsQuic.Settings settings;
        uint length = (uint)sizeof(MsQuic.Settings);
        MsQuic.ThrowIfFailed(MsQuic.Api->GetParam(configuration.Handle, ConfigurationSettings, &length, &settings), "Reading the settings");
        return settings;
    }
}
