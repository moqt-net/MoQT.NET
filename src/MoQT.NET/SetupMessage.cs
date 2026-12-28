namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "SETUP": the first message that each side sends.</summary>
internal readonly ref struct SetupMessage
{
    public const ulong Type = 0x2F00;

    private const ulong PathOption = 0x1;
    private const ulong AuthorityOption = 0x5;
    private const ulong ImplementationOption = 0x7;

    /// <summary>The path and query of the URI that a client connects to.</summary>
    public ReadOnlySpan<byte> Path { get; private init; }

    /// <summary>The host and port of the URI that a client connects to.</summary>
    public ReadOnlySpan<byte> Authority { get; private init; }

    /// <summary>Writes the message. Only a client over plain QUIC names an authority and a path.</summary>
    public static void Write(MessageWriter writer, string? authority = null, string? path = null)
    {
        writer.Begin(Type);
        WriteOption(writer, PathOption, path);
        WriteOption(writer, AuthorityOption, authority);
        WriteOption(writer, ImplementationOption, "MoQT.NET");
        writer.End();
    }

    /// <summary>Reads the body, and passes over the options that aren't known here.</summary>
    public static SetupMessage Read(ReadOnlySpan<byte> body)
    {
        var reader = new MessageReader(body);
        ReadOnlySpan<byte> path = default;
        ReadOnlySpan<byte> authority = default;
        while (!reader.IsAtEnd)
        {
            switch (reader.ReadKey())
            {
                case PathOption:
                    path = reader.ReadBytes();
                    break;
                case AuthorityOption:
                    authority = reader.ReadBytes();
                    break;
                case var unknown:
                    reader.SkipValue(unknown);
                    break;
            }
        }

        return new() { Path = path, Authority = authority };
    }

    private static void WriteOption(MessageWriter writer, ulong key, string? value)
    {
        if (value is not null)
        {
            writer.WriteKey(key);
            writer.WriteString(value);
        }
    }
}
