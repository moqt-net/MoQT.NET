# MoQT.NET

Media over QUIC Transport (MoQT) for .NET, written from the IETF drafts.

**Status: early development.** Clients and servers can publish and subscribe over QUIC and WebTransport, and browsers can connect too. Expect everything to change before 1.0.

## Which drafts

MoQT.NET targets [draft 23](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-23), [draft 22](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-22) and [draft 18](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-18) of MoQT. The IETF's MoQ working group is still writing the standard, and drafts often aren't compatible with each other, so check that the relay or client on the other end supports one of these.

## Build it

You need the [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0) and Microsoft's QUIC library, [MsQuic](https://github.com/microsoft/msquic) 2.4.3 or later. On Linux, that's `libmsquic` from Microsoft's package repository.

```sh
dotnet build
dotnet test
```

To see which drafts a relay speaks, and whether it passes a message on, try it:

```sh
dotnet run --project samples/CheckRelays relay.example.com:443
```

Without an address, it tries two public test relays.

## See it work

The [guide](https://github.com/moqt-net/MoQT.NET/blob/main/docs/guide.md) shows how to publish and subscribe, run a server and let browsers in. The [benchmarks](https://github.com/moqt-net/MoQT.NET/blob/main/docs/benchmarks.md) compare it with other MoQT libraries.

[samples/Chat](https://github.com/moqt-net/MoQT.NET/tree/main/samples/Chat) is an ASP.NET Core application with a chat that others can follow over MoQT. Each of these needs a terminal of its own:

```sh
dotnet dev-certs https # Once, for the certificate.
dotnet run --project samples/Chat

curl --no-buffer http://localhost:5000/messages

curl --data "" "http://localhost:5000/messages?text=Hello"
```

With `--relay moqt://relay.example.com` after the first one, the messages go through a relay.

## Taking part

- [CONTRIBUTING.md](https://github.com/moqt-net/MoQT.NET/blob/main/CONTRIBUTING.md) explains how to send a change.
- [SECURITY.md](https://github.com/moqt-net/MoQT.NET/blob/main/SECURITY.md) explains how to report a security problem privately.

## License

[MIT](https://github.com/moqt-net/MoQT.NET/blob/main/LICENSE)
