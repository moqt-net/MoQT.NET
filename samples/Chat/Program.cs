// A chat that applications can follow over MoQT, from here or through a relay. The README says how to run it.
using System.Runtime.CompilerServices;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Chat;
using MoQT.NET;

const int Port = 4443;
using X509Certificate2 certificate = FindDevelopmentCertificate();
string trustedFile = Path.Combine(AppContext.BaseDirectory, "trusted.pem"); // The only certificate that a follower takes.
await File.WriteAllTextAsync(trustedFile, certificate.ExportCertificatePem());

WebApplicationBuilder builder = WebApplication.CreateSlimBuilder(args);
Uri? relay = builder.Configuration["relay"] is { } address ? new(address) : null;
MoqtOptions relayOptions = builder.Configuration["draft"] switch
{
    "18" => new MoqtOptions { Drafts = [MoqtDraft.Draft18] },
    "22" => new MoqtOptions { Drafts = [MoqtDraft.Draft22] },
    _ => new MoqtOptions(), // The library's default drafts.
};
var chat = new PublishedTrack(new(["moqt-net", "chat"], Guid.NewGuid().ToString("N"))); // A name that nobody else uses at a public relay.
builder.Services.AddSingleton(chat);
TrackName followedName = chat.Name;
if (builder.Configuration["follow"] is { } name)
{
    followedName = new(["moqt-net", "chat"], name); // The chat of another application, which this one only follows.
}
else
{
    builder.Services.AddMoqtServer<ChatHandler>(Port, certificate);
    if (relay is not null)
    {
        builder.Services.AddHostedService(services => ActivatorUtilities.CreateInstance<RelayPublisher>(services, relay, relayOptions));
    }
}

await using WebApplication app = builder.Build();
app.MapPost("/messages", async context =>
{
    await using GroupWriter group = chat.StartGroup(); // Each message is a group of its own, so that it doesn't wait for another one.
    await group.WriteAsync(Encoding.UTF8.GetBytes(context.Request.Query["text"].ToString()), context.RequestAborted);
});
app.MapGet("/messages", context => TypedResults.ServerSentEvents(FollowAsync(context.RequestAborted)).ExecuteAsync(context));

await app.StartAsync();
await Task.Delay(Timeout.Infinite, app.Lifetime.ApplicationStopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
await chat.DisposeAsync(); // Before the server stops, so that everyone who follows the chat gets all of it, and then its end.
await app.StopAsync();

// Does what another application would do to follow the chat.
async IAsyncEnumerable<string> FollowAsync([EnumeratorCancellation] CancellationToken aborted)
{
    await using MoqtSession session = relay is null
        ? await MoqtSession.ConnectAsync(new($"moqt://localhost:{Port}"), new() { TrustedCertificateFile = trustedFile }, aborted)
        : await MoqtSession.ConnectAsync(relay, relayOptions, aborted);
    Console.WriteLine($"Following {followedName} over {session.Draft}.");
    await using SubscribedTrack followed = await session.SubscribeAsync(followedName, cancellationToken: aborted);
    await foreach (MoqtObject message in followed.WithCancellation(aborted))
    {
        yield return Encoding.UTF8.GetString(message.Payload.Span);
    }
}

static X509Certificate2 FindDevelopmentCertificate()
{
    using var store = new X509Store(StoreName.My, StoreLocation.CurrentUser);
    store.Open(OpenFlags.ReadOnly);
    return store.Certificates.Find(X509FindType.FindBySubjectDistinguishedName, "CN=localhost", validOnly: false)
        .Where(found => found.HasPrivateKey).MaxBy(found => found.NotAfter) // There can be an expired one too.
        ?? throw new InvalidOperationException("There is no development certificate. Run \"dotnet dev-certs https\" first.");
}
