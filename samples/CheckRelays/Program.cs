// Sends a message through MoQT relays, from one session to another, and prints how each step went: dotnet run --project samples/CheckRelays [host:port/path ...]
using System.Diagnostics;
using System.Text;
using MoQT.NET;
using MoQT.NET.Quic;

string[] relays = args.Length > 0 ? args : ["moq-ng.cloudflare.mediaoverquic.com:443", "relay.moqtail.dev:443"];
MoqtDraft[][] offers = [[MoqtDraft.Draft22, MoqtDraft.Draft18], [MoqtDraft.Draft18]];
bool allWork = true;
foreach (string relay in relays)
{
    bool works = false;
    foreach (MoqtDraft[] offer in offers)
    {
        works |= await SendAsync(new Uri($"moqt://{relay}"), offer);
    }

    allWork &= works;
}

return allWork ? 0 : 1;

static async Task<bool> SendAsync(Uri relay, MoqtDraft[] offer)
{
    Console.Write($"{relay.Authority}, offering {string.Join(" and ", offer)}: ");
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    long start = Stopwatch.GetTimestamp();
    try
    {
        await using QuicConnection from = await ConnectAsync(relay, offer, timeout.Token);
        MoqtSession publisher = await StartAsync(relay, from, timeout.Token);
        Report($"{from.Draft} session");

        // Nobody else uses this name, so the relay has nothing from an earlier run.
        var track = new TrackName(["moqt-net", Guid.NewGuid().ToString()], "chat");
        Publication publication = await publisher.PublishAsync(track, new(), properties: [], timeout.Token);
        Report("track offered");

        await using QuicConnection to = await ConnectAsync(relay, offer, timeout.Token);
        Subscription subscription = await (await StartAsync(relay, to, timeout.Token)).SubscribeAsync(track, new(), timeout.Token);
        Report("subscribed");

        string message = await RepeatUntilReceivedAsync(publication, subscription, timeout.Token).WaitAsync(timeout.Token);
        Report($"\"{message}\" received");
        Console.WriteLine("done");
        return true;
    }
    catch (Exception e) when (e is QuicException or SessionException or RequestException or NotSupportedException or OperationCanceledException)
    {
        Console.WriteLine(e is OperationCanceledException ? "nothing more within 10 seconds" : e.Message);
        return false;
    }

    void Report(string step) => Console.Write($"{step} after {Stopwatch.GetElapsedTime(start).TotalMilliseconds:F0} ms, ");
}

static Task<QuicConnection> ConnectAsync(Uri relay, MoqtDraft[] offer, CancellationToken cancellationToken) =>
    QuicConnection.ConnectAsync(relay.Host, (ushort)relay.Port, offer, trustedCertificateFile: null, cancellationToken);

static Task<MoqtSession> StartAsync(Uri relay, QuicConnection connection, CancellationToken cancellationToken) =>
    MoqtSession.StartAsync(connection, isServer: false, new(relay.Authority, relay.PathAndQuery), cancellationToken);

// The relay can take a while to pass the subscription on, so the first messages can get lost.
static async Task<string> RepeatUntilReceivedAsync(Publication publication, Subscription subscription, CancellationToken cancellationToken)
{
    Task<string> receiving = ReceiveAsync(subscription, cancellationToken);
    for (ulong group = 0; !receiving.IsCompleted; group++)
    {
        cancellationToken.ThrowIfCancellationRequested();
        SubgroupSender sender = publication.OpenSubgroup(group);
        await sender.WriteAsync(0, Encoding.UTF8.GetBytes($"message {group}"));
        await sender.EndAsync();
        await Task.WhenAny(receiving, Task.Delay(200, cancellationToken));
    }

    return await receiving;
}

static async Task<string> ReceiveAsync(Subscription subscription, CancellationToken cancellationToken)
{
    SubgroupReader reader = await subscription.ReadSubgroupsAsync(cancellationToken).FirstAsync(cancellationToken);
    await reader.ReadAsync();
    byte[] payload = new byte[Math.Min(reader.PayloadLength, 100)];
    int count = await reader.ReadPayloadAsync(payload);
    return Encoding.UTF8.GetString(payload, 0, count);
}
