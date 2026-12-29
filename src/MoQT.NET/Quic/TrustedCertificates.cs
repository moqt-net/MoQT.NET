using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace MoQT.NET.Quic;

/// <summary>
/// Checks a server's certificate against the ones in a file, in place of the system's. MsQuic can't do that on Windows.
/// Its own check is off then, so this has to do all of it, except for revoked certificates, which MsQuic wouldn't notice either.
/// </summary>
internal sealed class TrustedCertificates
{
    private const string ServerAuthentication = "1.3.6.1.5.5.7.3.1"; // RFC 5280, section "Extended Key Usage"

    private readonly X509Certificate2Collection _roots = [];

    /// <param name="file">A PEM file.</param>
    public TrustedCertificates(string file)
    {
        try
        {
            _roots.ImportFromPemFile(file);
        }
        catch (Exception e) when (e is CryptographicException or IOException or UnauthorizedAccessException)
        {
            throw new QuicException($"The file with the certificate to trust can't be read. {e.Message}", inner: e);
        }

        if (_roots.Count == 0)
        {
            throw new QuicException("The file with the certificate to trust has none in the PEM format.");
        }
    }

    /// <summary>Says what's wrong with a server's certificate, or null if it can be trusted.</summary>
    /// <param name="certificate">The certificate, in the DER format.</param>
    /// <param name="others">Those that the server sent with it, as a PKCS 7 list. They can lead to a trusted one, but aren't trusted themselves.</param>
    /// <param name="host">The server's name or IP address.</param>
    public string? FindProblem(ReadOnlySpan<byte> certificate, ReadOnlySpan<byte> others, string host)
    {
        using var chain = new X509Chain();
        X509ChainPolicy policy = chain.ChainPolicy;
        try
        {
            using X509Certificate2 own = X509CertificateLoader.LoadCertificate(certificate);
            policy.TrustMode = X509ChainTrustMode.CustomRootTrust;
            policy.CustomTrustStore.AddRange(_roots);
            policy.ApplicationPolicy.Add(new Oid(ServerAuthentication));
            policy.RevocationMode = X509RevocationMode.NoCheck;
            policy.DisableCertificateDownloads = true; // MsQuic waits for this.
            if (!others.IsEmpty)
            {
#pragma warning disable SYSLIB0057 // The newer loader can't read these lists.
                policy.ExtraStore.Import(others);
#pragma warning restore SYSLIB0057
            }

            return !chain.Build(own) ? string.Join(", ", chain.ChainStatus.Select(status => status.Status))
                : own.MatchesHostname(host) ? null
                : $"It isn't for {host}.";
        }
        catch (Exception e)
        {
            return e.Message; // An exception can't go through MsQuic, and whatever it was, the certificate hasn't passed.
        }
        finally
        {
            foreach (X509Certificate2 used in chain.ChainElements.Select(element => element.Certificate).Concat(policy.ExtraStore))
            {
                used.Dispose();
            }
        }
    }
}
