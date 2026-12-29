using System.Security.Cryptography.X509Certificates;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests.Quic;

public sealed class TrustedCertificatesTests : IDisposable
{
    private readonly X509Certificate2 _root = TestCertificate.CreateAuthority("root");
    private readonly string _file = Path.GetTempFileName();

    public void Dispose()
    {
        _root.Dispose();
        File.Delete(_file);
    }

    [Theory]
    [InlineData("localhost", null)]
    [InlineData("::1", null)]
    [InlineData("127.0.0.1", "127.0.0.1")]
    [InlineData("example.com", "example.com")]
    [InlineData("localhost", "NotTimeValid", -5)]
    [InlineData("localhost", "NotTimeValid", 1)]
    [InlineData("localhost", "NotValidForUsage", -1, TestCertificate.ClientUsage)]
    public void A_certificate_has_to_fit_the_host_the_date_and_a_server(string host, string? problem, int startsIn = -1, string usage = TestCertificate.ServerUsage)
    {
        using X509Certificate2 own = TestCertificate.Create(_root, startsIn, usage);

        string? found = Trust(_root).FindProblem(own.RawData, [], host);

        Assert.Equal(problem is null, found is null);
        Assert.Contains(problem ?? "", found ?? "", StringComparison.Ordinal);
    }

    [Fact]
    public void Only_the_file_says_which_roots_to_trust()
    {
        using X509Certificate2 intermediate = TestCertificate.CreateAuthority("intermediate", _root);
        using X509Certificate2 own = TestCertificate.Create(intermediate);
        using X509Certificate2 otherRoot = TestCertificate.CreateAuthority("root");
        X509Certificate2Collection sent = [intermediate, _root];
        byte[] others = sent.Export(X509ContentType.Pkcs7)!;

        Assert.Null(Trust(_root).FindProblem(own.RawData, others, "localhost"));
        Assert.NotNull(Trust(_root).FindProblem(own.RawData, [], "localhost")); // Without the intermediate one, nothing leads to the root.
        Assert.NotNull(Trust(otherRoot).FindProblem(own.RawData, others, "localhost")); // The server sent its own root, which doesn't count.
    }

    [Fact]
    public void Something_that_cant_be_checked_isnt_trusted()
    {
        TrustedCertificates trusted = Trust(_root);
        using X509Certificate2 own = TestCertificate.Create(_root);

        Assert.NotNull(trusted.FindProblem([], [], "localhost"));
        Assert.NotNull(trusted.FindProblem([1, 2, 3], [], "localhost"));
        Assert.NotNull(trusted.FindProblem(own.RawData, [1, 2, 3], "localhost"));
        Assert.NotNull(trusted.FindProblem(own.RawData, [], null!));
    }

    [Fact]
    public void The_file_needs_a_certificate()
    {
        Assert.Throws<QuicException>(() => new TrustedCertificates("missing.pem"));
        Assert.Throws<QuicException>(() => new TrustedCertificates(_file)); // Which is empty.
    }

    private TrustedCertificates Trust(X509Certificate2 root)
    {
        File.WriteAllText(_file, root.ExportCertificatePem());
        return new(_file);
    }
}
