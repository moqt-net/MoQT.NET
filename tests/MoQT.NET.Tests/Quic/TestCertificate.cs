using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace MoQT.NET.Tests.Quic;

internal static class TestCertificate
{
    public const string ServerUsage = "1.3.6.1.5.5.7.3.1";
    public const string ClientUsage = "1.3.6.1.5.5.7.3.2";

    /// <summary>Makes a certificate for localhost and ::1.</summary>
    /// <param name="issuer">Who signs it. Without one, it's self-signed.</param>
    /// <param name="startsIn">In how many days it starts to be valid, for two days.</param>
    /// <param name="usage">What it's for.</param>
    public static X509Certificate2 Create(X509Certificate2? issuer = null, int startsIn = -1, string usage = ServerUsage)
    {
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("localhost");
        names.AddIpAddress(IPAddress.IPv6Loopback);
        return Create("localhost", issuer, startsIn, names.Build(), new X509EnhancedKeyUsageExtension([new Oid(usage)], critical: false));
    }

    /// <summary>Makes a certificate that can sign others.</summary>
    public static X509Certificate2 CreateAuthority(string name, X509Certificate2? issuer = null) =>
        Create(name, issuer, startsIn: -1, X509BasicConstraintsExtension.CreateForCertificateAuthority());

    private static X509Certificate2 Create(string name, X509Certificate2? issuer, int startsIn, params X509Extension[] extensions)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest($"CN={name}", key, HashAlgorithmName.SHA256);
        foreach (X509Extension extension in extensions)
        {
            request.CertificateExtensions.Add(extension);
        }

        DateTimeOffset start = DateTimeOffset.UtcNow.AddDays(startsIn);
        using X509Certificate2 made = issuer is null
            ? request.CreateSelfSigned(start, start.AddDays(2))
            : request.Create(issuer.SubjectName, X509SignatureGenerator.CreateForECDsa(issuer.GetECDsaPrivateKey()!), start, start.AddDays(2), RandomNumberGenerator.GetBytes(8))
                .CopyWithPrivateKey(key);
        return X509CertificateLoader.LoadPkcs12(made.Export(X509ContentType.Pkcs12), password: null, X509KeyStorageFlags.Exportable); // Windows can't use a key that's only in memory.
    }
}
