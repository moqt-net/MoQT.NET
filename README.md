# MoQT.NET

Media over QUIC Transport (MoQT) for .NET, written from the IETF drafts.

**Status: early development.** The library can't connect to anything yet, and nothing is on NuGet. Expect everything to change.

## Which drafts

MoQT.NET targets [draft 22](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-22) and [draft 18](https://datatracker.ietf.org/doc/html/draft-ietf-moq-transport-18) of MoQT. The IETF's MoQ working group is still writing the standard, and drafts often aren't compatible with each other, so check that the relay or client on the other end supports one of these.

## Build it

You need the [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0) and Microsoft's QUIC library, [MsQuic](https://github.com/microsoft/msquic). On Linux, that's `libmsquic` from Microsoft's package repository.

```sh
dotnet build
dotnet test
```

To see which drafts a relay speaks, and whether it passes a message on, try it:

```sh
dotnet run --project samples/CheckRelays relay.example.com:443
```

Without an address, it tries two public test relays.

## Taking part

- [CONTRIBUTING.md](CONTRIBUTING.md) explains how to send a change.
- [SECURITY.md](SECURITY.md) explains how to report a security problem privately.

## License

[MIT](LICENSE)
