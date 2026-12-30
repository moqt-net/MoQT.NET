# Guide

A **track** is a series of **objects**, for example the pictures of a camera. They come in **groups**, and each group can be understood without the ones before it. One side publishes a track, and others subscribe to it, directly or through a relay. The library moves bytes and doesn't care what's in them.

## Install

```sh
dotnet add package MoQT.NET --prerelease
```

For a server in an ASP.NET Core application, add `MoQT.NET.AspNetCore` in the same way. You need .NET 10 and Microsoft's QUIC library, MsQuic 2.4.3 or later:

- **Windows:** it comes with .NET.
- **Linux:** install `libmsquic` from Microsoft's package repository, [packages.microsoft.com](https://packages.microsoft.com). We test on Ubuntu.
- **macOS:** `brew install libmsquic`, and set `DYLD_FALLBACK_LIBRARY_PATH=/opt/homebrew/lib` so that .NET finds it. We only test a server there, with Safari.

## Subscribe

```csharp
await using MoqtSession session = await MoqtSession.ConnectAsync(new Uri("moqt://relay.example.com"));
await using SubscribedTrack track = await session.SubscribeAsync(new TrackName(["cameras", "garden"], "video"));
await foreach (MoqtObject item in track)
{
    Console.WriteLine($"Group {item.Group}, object {item.Id}, {item.Payload.Length} bytes");
}
```

- `item.Payload` is only valid until the loop goes on, because its memory is used again. Copy what you want to keep.
- Read all the time. What isn't read holds the publisher back, in the end for all tracks of the session.
- For objects that are too large to have in memory, use `ReadSubgroupsAsync` in place of the loop. Read its groups in order or side by side, because one that you leave unread can keep newer ones from arriving.

## Publish

```csharp
await using var track = new PublishedTrack(new TrackName(["cameras", "garden"], "video"));
await session.PublishAsync(track); // Offers it to a relay. When clients connect to you, accept their requests instead, as below.

await using (GroupWriter group = track.StartGroup())
{
    await group.WriteAsync(keyFrame);
    await group.WriteAsync(nextFrame);
}
```

A track can have any number of subscribers, in any number of sessions. A new subscriber starts with the next object, so start groups often enough. `TrySendDatagram` sends a small object that may get lost, and nothing sends it again.

## Live or complete

By default, a track is complete: nothing is skipped, and a slow subscriber makes `WriteAsync` wait. That suits chat and files. For sound and video, give it an age:

```csharp
var video = new PublishedTrack(name, Delivery.Live(TimeSpan.FromSeconds(2)));
```

Whatever is older is skipped then, and `WriteAsync` never waits. A subscriber can choose this for itself too, in `SubscribeAsync`.

## Accept clients

In an ASP.NET Core application, use the package `MoQT.NET.AspNetCore`:

```csharp
builder.Services.AddMoqtServer<CameraHandler>(4443, certificate);
builder.Services.AddSingleton(_ => new PublishedTrack(new TrackName(["cameras", "garden"], "video")));

internal sealed class CameraHandler(PublishedTrack video) : MoqtHandler
{
    public override async Task ServeAsync(MoqtSession session, CancellationToken stopping)
    {
        await foreach (SubscribeRequest request in session.ReadRequestsAsync(stopping))
        {
            await (request.Track == video.Name ? request.AcceptAsync(video) : request.RejectAsync(RequestError.DoesNotExist));
        }
    }
}
```

Each session gets a handler of its own. `session.RequestedAddress` is the address that the client asked for, which is a good place for a token. Check it before you accept anything, and don't log it.

To take tracks that clients offer, set `AcceptsOffers` in the options and read `session.ReadOffersAsync()`.

Without ASP.NET Core, `MoqtListener` hands out the sessions:

```csharp
await using var listener = new MoqtListener(4443, certificate);
await foreach (MoqtSession session in listener)
{
    _ = ServeAsync(session); // Dispose of the session at the end.
}
```

The port is a UDP port, so open it for UDP in the firewall.

## Browsers

Web pages connect to the same port over WebTransport, at an address like `https://example.com:4443`, with a JavaScript library for draft 18 or 22. All websites are refused until you list them:

```csharp
builder.Services.AddMoqtServer<CameraHandler>(4443, certificate, new MoqtOptions { AllowedOrigins = ["https://example.com"] });
```

Without that list, the websites in the application's default CORS policy count. For a `MoqtListener` of your own, `IsOriginAllowed` decides then.

## Certificates

- A server needs a certificate with its private key. On Windows, load it from a PFX file or the Windows store, because a key that's only in memory doesn't work there.
- `TrustedCertificateFile` in a client's options names a certificate to trust, for example your own while you develop.
- To replace a certificate without a restart, make the listener yourself and call `UseCertificate`.

## When something goes wrong

- `MoqtException` means that the session or the track failed. `ErrorCode` is the other side's code, if it gave one.
- `RequestException` is one of those, for a request that the other side refused. `Error` says why, and `RetryInterval` when to try again.
- `session.Closed` completes when a session ends, with the reason. There's no automatic reconnecting.
- `session.GetStatistics()` has the round trip, bytes and lost packets. The ASP.NET Core package logs them at the level Debug when a session ends.

## Settings

Every limit and timeout of ours can be changed in `MoqtOptions` and `PublishedTrack`, and their descriptions say what each one costs. These are worth knowing:

- `CongestionControl`: choose `Bbr` to send video over links that lose about 1 in 100 packets, like some mobile networks. The default, `Cubic`, can fall far behind there.
- `StreamWindow`: how much of a group can arrive before a round trip is needed. With 256 KiB, larger objects take longer over long distances.
- `MaxRetainedBufferSize`: a track keeps the memory of objects up to 1 MiB for the next ones. If yours are larger, raise it.
- `MaxUnreadBytes`: how much a session can hold before you read it. With the defaults, a client can make a server hold up to 48 MiB.
