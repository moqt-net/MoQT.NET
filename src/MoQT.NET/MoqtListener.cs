using System.Collections.Concurrent;
using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Accepts sessions from clients, on all addresses of this machine. Take them with <c>await foreach</c>.</summary>
/// <remarks>
/// The other side of a session can make it hold up to 48 MiB, if the application doesn't read what arrives. So limit how many sessions you take
/// at once, or how many each client can have.
/// <para>
/// A client has 10 seconds to start its session. Up to 1000 can be starting or waiting to be taken, and any others are refused.
/// </para>
/// <para>
/// On Windows, the private key of a certificate can't be only in memory, as it is after reading PEM files, because Windows itself uses the key.
/// Load the certificate from a PFX file or from the Windows certificate store.
/// </para>
/// </remarks>
public sealed class MoqtListener : IAsyncEnumerable<MoqtSession>, IAsyncDisposable
{
    private const int MaxWaiting = 1000;

    private readonly ConcurrentDictionary<QuicConnection, MoqtSession?> _waiting = new(); // With its session, once it has started.
    private readonly Channel<QuicConnection> _started = Channel.CreateUnbounded<QuicConnection>();
    private readonly QuicListener _listener;

    /// <summary>Starts to listen.</summary>
    /// <param name="port">The UDP port, or 0 for any free one.</param>
    /// <param name="certificate">The server's certificate, with its private key.</param>
    /// <param name="options">How to accept clients, if the defaults don't fit.</param>
    /// <param name="chain">
    /// The intermediate certificates, which most authorities give out together with the server's own. Clients need them to check that one.
    /// It can contain the server's certificate too, as the usual fullchain.pem does. The root certificate isn't needed.
    /// Windows doesn't take them from here. It sends those that are in its store for intermediate certificates, so install them there.
    /// </param>
    /// <exception cref="ArgumentException">The certificate has no private key.</exception>
    /// <exception cref="MoqtException">The port is taken, the certificate can't be used, or MsQuic isn't installed.</exception>
    public MoqtListener(int port, X509Certificate2 certificate, MoqtOptions? options = null, X509Certificate2Collection? chain = null)
    {
        options ??= new();
        ArgumentOutOfRangeException.ThrowIfZero(options.Drafts.Count, nameof(options));
        _listener = new(new(IPAddress.IPv6Any, port), [.. options.Drafts], ToList(certificate, chain), () => _waiting.Count < MaxWaiting, connection => _ = StartAsync(connection, options.AcceptsOffers));
    }

    /// <summary>Tells about each client that connected but didn't start a session, and why. The listener goes on.</summary>
    public event EventHandler<MoqtException>? ClientFailed;

    /// <summary>The UDP port.</summary>
    public int Port => _listener.Port;

    /// <summary>Waits for each new session, until the listener is disposed of. Dispose of each session when you're done with it.</summary>
    /// <param name="cancellationToken">Stops waiting. Another loop can go on after it.</param>
    public async IAsyncEnumerator<MoqtSession> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        await foreach (QuicConnection connection in _started.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
        {
            if (_waiting.TryRemove(connection, out MoqtSession? session))
            {
                yield return session!;
            }
        }
    }

    /// <summary>Uses another certificate for new clients, for example because the old one is about to expire. Open sessions aren't affected.</summary>
    /// <param name="certificate">The new certificate, with its private key. On Windows, that can't be only in memory.</param>
    /// <param name="chain">The intermediate certificates that belong to it. On Windows, they have to be installed too.</param>
    /// <exception cref="ArgumentException">The certificate has no private key.</exception>
    /// <exception cref="MoqtException">The certificate can't be used. The listener goes on with the old one.</exception>
    /// <exception cref="ObjectDisposedException">The listener is over.</exception>
    public void UseCertificate(X509Certificate2 certificate, X509Certificate2Collection? chain = null) => _listener.Use(ToList(certificate, chain));

    /// <summary>Stops listening, and closes the sessions that nobody has taken yet. The others stay open.</summary>
    public async ValueTask DisposeAsync()
    {
        _listener.Dispose();
        _started.Writer.TryComplete();
        QuicConnection[] left = [.. _waiting.Keys];
        _waiting.Clear();
        await Task.WhenAll(left.Select(connection => connection.CloseAsync(errorCode: 0))).ConfigureAwait(false);
    }

    private static X509Certificate2Collection ToList(X509Certificate2 certificate, X509Certificate2Collection? chain)
    {
        ArgumentNullException.ThrowIfNull(certificate);
        if (!certificate.HasPrivateKey)
        {
            throw new ArgumentException("The certificate has no private key.", nameof(certificate));
        }

        // The others go without their private keys, if they have any, because MsQuic would take the first key for the server's.
        return [certificate, .. (chain ?? []).Where(other => !other.Equals(certificate)).Select(other => X509CertificateLoader.LoadCertificate(other.RawData))];
    }

    private async Task StartAsync(QuicConnection connection, bool acceptsOffers)
    {
        _waiting[connection] = null;
        using var limit = new CancellationTokenSource(MoqtSession.StartLimit);
        try
        {
            await connection.Connected.WaitAsync(limit.Token).ConfigureAwait(false);
            _waiting[connection] = await MoqtSession.StartAsync(connection, isServer: true, new(), limit.Token, acceptsOffers).ConfigureAwait(false);
            if (!_started.Writer.TryWrite(connection))
            {
                await connection.CloseAsync(errorCode: 0).ConfigureAwait(false); // The listener was disposed of meanwhile.
            }
        }
        catch (Exception e)
        {
            await connection.CloseAsync(errorCode: 0).ConfigureAwait(false);
            if (_waiting.TryRemove(connection, out _))
            {
                ClientFailed?.Invoke(this, e as MoqtException ?? new MoqtException("The client didn't start its session in time.", inner: e));
            }
        }
    }
}
