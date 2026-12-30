using System.Runtime.CompilerServices;
using MoQT.NET.Quic;
using MoQT.NET.Tests.WebTransport;
using MoQT.NET.WebTransport;

namespace MoQT.NET.Tests.Quic;

/// <summary>Connects like a page of https://example.com, but on our own QUIC layer.</summary>
internal sealed record TestPage(QuicConnection Quic, WebTransportConnection Session)
{
    public const string Origin = "https://example.com";

    /// <summary>Connects with HTTP/3, which our own clients can't offer yet.</summary>
    public static async Task<TestPage> ConnectAsync(MoqtListener listener, string trustedFile)
    {
        var http = new MoqtDraft22();
        AlpnOf(http) = GC.AllocateUninitializedArray<byte>(HttpConnection.Alpn.Length, pinned: true);
        HttpConnection.Alpn.CopyTo(AlpnOf(http));
        MoqtOptions options = new() { Drafts = [http], TrustedCertificateFile = trustedFile };
        QuicConnection quic = await QuicConnection.ConnectAsync("localhost", (ushort)listener.Port, options, TestContext.Current.CancellationToken);
        Assert.True(quic.IsHttp);
        return new(quic, new(quic, new(), (_, _, _, _) => throw new InvalidOperationException()));
    }

    /// <summary>Asks for a session, and returns the status of the answer.</summary>
    /// <param name="draft">The draft to offer.</param>
    /// <param name="id">The ID that the stream of the request will have.</param>
    public Task<string> AskAsync(MoqtDraft draft, ulong id = 0) => WebTransportPair.AskAsync(
        Quic,
        Session,
        draft,
        id,
        (":method", "CONNECT"),
        (":scheme", "https"),
        (":authority", "localhost"),
        (":path", "/"),
        (":protocol", "webtransport"),
        ("origin", Origin),
        ("wt-available-protocols", $"\"moqt-{draft.Number}\""));

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_alpn")]
    private static extern ref byte[] AlpnOf(MoqtDraft draft);
}
