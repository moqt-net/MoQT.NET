// Connects to MoQT relays and prints what each one agreed to: dotnet run --project samples/CheckRelays [host:port ...]
using System.Diagnostics;
using MoQT.NET;
using MoQT.NET.Quic;

string[] relays = args.Length > 0 ? args : ["moq-ng.cloudflare.mediaoverquic.com:443", "relay.moqtail.dev:443"];
MoqtDraft[][] offers = [[MoqtDraft.Draft22, MoqtDraft.Draft18], [MoqtDraft.Draft18]];
bool allConnected = true;
foreach (string relay in relays)
{
    bool connected = false;
    foreach (MoqtDraft[] offer in offers)
    {
        connected |= await ConnectAsync(new Uri($"moqt://{relay}"), offer);
    }

    allConnected &= connected;
}

return allConnected ? 0 : 1;

static async Task<bool> ConnectAsync(Uri relay, MoqtDraft[] offer)
{
    Console.Write($"{relay.Authority}, offering {string.Join(" and ", offer)}: ");
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    long start = Stopwatch.GetTimestamp();
    try
    {
        await using QuicConnection connection = await QuicConnection.ConnectAsync(
            relay.Host, (ushort)relay.Port, offer, trustedCertificateFile: null, timeout.Token);
        Console.WriteLine(
            $"{connection.Draft} in {Stopwatch.GetElapsedTime(start).TotalMilliseconds:F0} ms, datagrams up to {connection.MaxDatagramSize} bytes");
        return true;
    }
    catch (Exception e) when (e is QuicException or OperationCanceledException)
    {
        Console.WriteLine(e is QuicException ? e.Message : "no answer within 10 seconds");
        return false;
    }
}
