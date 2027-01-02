# Guide

MoQT sends live data, like video, sound or chat, from one place to many as it's made.

- **Publishing** means offering a stream of data under a name, for example the video of the camera in the garden. You write each picture once, and everyone who wants it gets it.
- **Subscribing** means asking for such a stream by its name. From then on, new data arrives by itself, without asking again.
- A **relay** can stand in between. The publisher sends everything once to the relay, and the relay passes it on to all subscribers. Without one, subscribers connect to the publisher.

Such a stream is a **track**. It consists of **objects**, for example one for each picture. They come in **groups**, and each group can be understood without the ones before it, so a new subscriber can start with any of them. The library moves bytes and doesn't care what's in them.

## Install

```sh
dotnet add package MoQT.NET
```

For a server in an ASP.NET Core application, add `MoQT.NET.AspNetCore` in the same way.

You also need .NET 10 and MsQuic 2.4.3 or later, which is Microsoft's library for QUIC. Our packages don't bring it along. Without it, connecting or listening fails with an error that says what to install.

- **Windows:** nothing to do, because it's a part of .NET.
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

- With `https://` in place of `moqt://`, the same goes over WebTransport. Use it for a server that doesn't take plain QUIC. Both need UDP.
- `item.Payload` is only valid until the loop goes on, because its memory is used again. Copy what you want to keep.
- Read all the time. What isn't read holds the publisher back, in the end for all tracks of the session.
- Some publishers split a group into subgroups, so that a lost packet or a slow line only holds up a part of it. Their objects come as they arrive, which can be in another order than they were written in. Sort by `item.Group` and `item.Id` if that matters. Within an `item.Subgroup`, they're always in order.
- For objects that are too large to have in memory, use `ReadSubgroupsAsync` in place of the loop. Read its groups in order or side by side, because one that you leave unread can keep newer ones from arriving.

### Start with the whole group

A new subscriber starts with the next object, which can be in the middle of a group. If it can't use that, like a video without its key frame, ask for the current group from its first object on:

```csharp
await using SubscribedTrack track = await session.SubscribeAsync(name, TrackStart.CurrentGroup);
```

What's already there of the group comes first, and then the rest. If the publisher doesn't have the group's beginning any more, you get the next group, and nothing of the current one. A `PublishedTrack` only keeps it with a `MaxNewestGroupSize`. Our relay always does, but if a track has no subscribers yet, the first one only gets the beginning if the publisher has kept it.

### Find out what there is

If you don't know the names, ask for the namespaces:

```csharp
await foreach (NamespaceChange change in session.FindNamespacesAsync(["cameras"]))
{
    Console.WriteLine($"{string.Join('/', change.Namespace)} {(change.IsPublished ? "is there" : "is gone")}"); // Like cameras/garden.
}
```

First come those that are there, and then every change. Which tracks there are in a namespace is for you and the publisher to agree on. Not every server answers this.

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

To send a track only when someone wants it, announce its namespace to the relay, and answer what it asks for:

```csharp
using Announcement announcement = await session.AnnounceAsync(["cameras", "garden"]); // For all tracks in it, until you dispose of this.
await foreach (SubscribeRequest request in session.ReadRequestsAsync())
{
    await (request.Track == track.Name ? request.AcceptAsync(track) : request.RejectAsync(RequestError.DoesNotExist));
}
```

A track can have any number of subscribers, in any number of sessions. A new subscriber starts with the next object, so start groups often enough. If you set `MaxNewestGroupSize`, the track keeps its newest group, and a subscriber can start with the whole of it. `TrySendDatagram` sends a small object that may get lost, and nothing sends it again.

### When the connection is lost

Nothing reconnects by itself. Keep the `PublishedTrack`, and publish it again in a new session:

```csharp
await session.Closed;
await using MoqtSession next = await MoqtSession.ConnectAsync(new Uri("moqt://relay.example.com")); // If this fails, try again a little later.
await next.PublishAsync(track);
```

Some relays wait for that, and then the subscribers don't have to do anything. If you set `MaxNewestGroupSize`, such a relay can also get what they missed, as long as no newer group has started.

You can also publish the same `PublishedTrack` in two sessions from the start, for example over two networks. A relay that takes both passes on each object once, and if one session is lost, the other one goes on. That only works in one program: another one would give its groups other numbers, so the subscribers would get both.

## Live or complete

By default, a track is complete: nothing is skipped, and a slow subscriber makes `WriteAsync` wait. That suits chat and files. For sound and video, give it an age:

```csharp
var video = new PublishedTrack(name, Delivery.Live(TimeSpan.FromSeconds(2)));
```

Whatever is older is skipped then, and `WriteAsync` never waits. A subscriber can choose this for itself too, in `SubscribeAsync`.

## Split a group

If a video has frames that no other frame needs, give them a stream of their own. On a slow line, they wait or are skipped, and the important ones go on:

```csharp
await using (GroupWriter group = video.StartGroup())
{
    SubgroupWriter extra = group.StartSubgroup(priority: 200); // Before the group's first object. A higher number goes later.
    await group.WriteAsync(keyFrame);
    await extra.WriteAsync(frameThatCanBeSkipped);
    await group.WriteAsync(nextFrame);
}
```

We sent a live video of 9.6 Mbit/s over a line that only has room for 7, where every second frame could be skipped. In one stream, about 66% of the important frames arrived, usually after 1 second. With a subgroup, all of them did, usually after 0.16 seconds, and 36% of the others.

- Keep the most important objects in the group itself. Some subscribers read nothing else.
- Subscribers can get the objects in another order than you wrote them in.
- When too much waits for a subscriber, a live track skips the least important subgroup first, and with it the less important ones of the same group.
- Each subgroup is a stream, and a subscriber only allows so many at a time. A few in each group are fine.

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

Some players first ask which namespaces there are, and only then subscribe. Set `Namespaces` in the options to answer them:

```csharp
var namespaces = new PublishedNamespaces();
namespaces.Add("cameras", "garden"); // For all tracks in it. It can change at any time.
var options = new MoqtOptions { Namespaces = namespaces };
```

Every client can see the whole list, so leave out what only some may know.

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

Web pages connect to the same port over WebTransport, at an address like `https://example.com:4443`, with a JavaScript library for draft 18, 22 or 23. All websites are refused until you list them:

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

Every limit and timeout of ours can be changed in `MoqtOptions` and `PublishedTrack`, and their descriptions say what each one costs. [All of them](#all-settings) are in the tables below. These are worth knowing first:

- `CongestionControl`: choose `Bbr` to send video over links that lose about 1 in 100 packets, like some mobile networks. The default, `Cubic`, can fall far behind there. Don't choose `Bbr` for other links: if a router on the way has only a small buffer, it sends far more than fits, gets slower itself, and leaves other traffic very little. Live video also arrives later with it.
- `StreamWindow`: how much of a group can arrive before a round trip is needed. For one fast track over a long distance, raise this first, before `MaxUnreadBytesPerStream`. A larger window leaves room for fewer unread groups, so raise `MaxUnreadBytes` with it if you leave groups unread.
- `MaxRetainedBufferSize`: a track keeps the memory of objects up to 1 MiB for the next ones. If yours are larger, raise it.
- `MaxUnreadBytes`: how much a session can hold before you read it. With the defaults, a client can make MoQT.NET hold up to 36 MiB; MsQuic holds its own received memory besides, which grows with this setting, so the process can hold more. A smaller value, or fewer streams, lowers it. Raise it for hundreds of Mbit/s over a single far connection, where this value divided by the round trip is the ceiling (about 335 Mbit/s at 100 ms).
- `MaxSessions` and `MaxSessionsPerAddress`: on a public server, set these to cap how many clients are connected at once, in total and from one address, so that no one can use up its memory. They are off by default. `MaxSessionsPerAddress` counts an IPv6 client against its /64; leave it well above the clients you expect from a single one, because people behind one office or mobile network share an address.

## All settings

Times are a `TimeSpan` and sizes are in bytes. 1 KiB is 1024 bytes, and 1 MiB is 1024 KiB.

### For each connection

These are in `MoqtOptions`, for `MoqtSession.ConnectAsync`, `MoqtListener` and `AddMoqtServer`.

| Setting | What it means | Default |
|---|---|---|
| `Drafts` | The versions of MoQT to offer. Both sides use the newest one that they share. | 23, 22 and 18 |
| `AcceptsOffers` | Whether the other side can offer you tracks. | no |
| `IsForRelay` | Whether the sessions are for a relay that is made with this library. | no |
| `Namespaces` | The namespaces that the other side finds if it asks which ones there are. | not set |
| `AllowedOrigins` | The websites whose pages can connect. Only for servers. | not set |
| `TrustedCertificateFile` | A PEM file with a certificate to trust in place of the system's. Only for clients. | not set |
| `ListenBacklog` | How many clients can be starting or wait for you to take them. Only for servers. | 1000 |
| `MaxSessions` | How many clients can be connected at once. Set it on a public server. Only for servers. | not set |
| `MaxSessionsPerAddress` | How many clients one address can have connected at once. Only for servers. | not set |
| `HandshakeTimeout` | How long starting a session can take. | 10 seconds |
| `IdleTimeout` | How long a connection stays open when nothing arrives. | 30 seconds |
| `KeepAliveInterval` | How often a quiet connection sends something, so that it stays open. | 10 seconds |
| `CloseTimeout` | How long closing a session waits for subscribers to get the end of their tracks. | 5 seconds |
| `MaxInboundBidirectionalStreams` | How many requests the other side can have open. Each track that it subscribes to or offers is one, and each question for namespaces. | 256 |
| `MaxInboundUnidirectionalStreams` | How many groups the other side can be sending at the same time, over all tracks. | 256 |
| `MaxUnreadBytesPerStream` | How much of a group is taken before you read it. | 64 KiB |
| `MaxUnreadBytes` | How much more can arrive in a session before you read it. | 4 MiB |
| `StreamWindow` | How much of a new group can arrive before a round trip is needed. | 256 KiB |
| `CongestionControl` | How this side finds out how fast it can send. | `Cubic` |
| `ReorderingTimeout` | How long data waits for the message that says which track it belongs to. | 5 seconds |
| `DrainTimeout` | How long to wait for the last groups of a track that has ended. | 1 minute |
| `UnreadTrackTimeout` | How long a live track's streams keep arriving unread before they're refused, so they can't hold up the other tracks. | 2 seconds |
| `MaxPendingRequests` | How many requests for tracks can wait for you, and how many offers can be open. | 1000 |
| `MaxFoundNamespaces` | How many namespaces the other side can have when you look for them. | 10000 |
| `RetryAfter` | When the other side can try again if too many requests were waiting. | 1 second |
| `MaxObjectSize` | The largest object that you can read as a whole. | 64 MiB |
| `MaxObjectPropertiesSize` | How large the properties of an object can be. | 64 KiB |
| `MaxWaitingDatagrams` | How many datagrams can wait to be sent, to be taken off a connection, and to be read on each track. | 256 |
| `MaxRequestHeadersSize` | How large the headers of a WebTransport request or its answer can be. | 16 KiB |

### For each track that you publish

These are in `PublishedTrack`. Whether it's live or complete is in its constructor, and it's complete by default.

| Setting | What it means | Default |
|---|---|---|
| `Priority` | Which track is sent first when there isn't room for all: 0 is first and 255 is last. | 128 |
| `GroupScheduling` | Which group is sent first when several wait for a subscriber. | `OldestFirst` |
| `MaxSubscriberBuffer` | How much can wait for one subscriber. After that, a complete track makes you wait, and a live one skips the oldest group, or first what [matters less](#split-a-group). | 8 MiB |
| `SubscriberTimeout` | How long a subscriber can hold you up while it takes less than `MinSubscriberBytes`. Then its subscription ends. | 10 seconds |
| `MinSubscriberBytes` | How much such a subscriber has to take in that time. | 64 KiB |
| `MaxNewestGroupSize` | How large the newest group can be, in bytes, to be kept for subscribers that join in the middle of it. With 0, none is kept. | 0 |
| `MaxRetainedBuffers` | For how many objects the track keeps the memory, to use it again. | 16 |
| `MaxRetainedBufferSize` | The largest object whose memory is kept. | 1 MiB |

### For the whole process

These are in the static `MoqtMemory`, and work only on Linux with the GNU C library.

| Setting | What it means | Default |
|---|---|---|
| `ReturnsToSystem` | Whether unused memory is given back to the operating system. | yes |
| `CooldownAfterSessionEnds` | The shortest time between givebacks after a session ends. | 5 seconds |
| `IntervalWhileSessionsOpen` | How often memory is given back while any session is open. | 30 seconds |

### Elsewhere

| Setting | What it means | Default |
|---|---|---|
| `delivery` in `SubscribeAsync` and `PublishRequest.AcceptAsync` | Whether a track that you subscribe to is live or complete for you. | complete |
| `IsOriginAllowed` in `MoqtListener` | Decides about each website while `AllowedOrigins` isn't set. With `AddMoqtServer`, the default CORS policy does. | none is allowed |
