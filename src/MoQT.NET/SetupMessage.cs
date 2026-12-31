using System.Text;
using System.Text.RegularExpressions;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "SETUP": the first message that each side sends.</summary>
/// <param name="Authority">The host and port of the URI that a client connects to. Null if it wasn't sent.</param>
/// <param name="Path">The path and query of that URI. Null if it wasn't sent.</param>
internal readonly partial record struct SetupMessage(string? Authority = null, string? Path = null)
{
    public const ulong Type = 0x2F00;

    private const string UriName = "[A-Za-z0-9_.~!$&'()*+,;=-]|%[0-9A-Fa-f]{2}";

    [GeneratedRegex($@"^(({UriName}|:)*@)?(\[[0-9A-Fa-f:.]+\]|({UriName})+)(:[0-9]*)?\z", RegexOptions.ExplicitCapture)]
    private static partial Regex AuthorityFormat { get; }

    [GeneratedRegex($@"^(/({UriName}|[:@/])*)?(\?({UriName}|[:@/?])*)?\z", RegexOptions.ExplicitCapture)]
    private static partial Regex PathFormat { get; }

    public void Write(MessageWriter writer)
    {
        writer.Begin(Type);
        WriteOption(writer, SetupOption.Path, Path);
        WriteOption(writer, SetupOption.Authority, Authority);
        WriteOption(writer, SetupOption.Implementation, "MoQT.NET");
        writer.End();
    }

    /// <summary>Names the server that a client connects to. Over WebTransport, that goes into the request in place of this message.</summary>
    public static SetupMessage For(Uri server)
    {
        string host = server.HostNameType == UriHostNameType.IPv6 ? server.Host : server.IdnHost; // Only the first one has its brackets.
        return new(server.IsDefaultPort ? host : $"{host}:{server.Port}", server.PathAndQuery);
    }

    /// <summary>Reads the body, and passes over the options that aren't known here.</summary>
    public static SetupMessage Read(ReadOnlySpan<byte> body)
    {
        var reader = new MessageReader(body);
        string? path = null;
        string? authority = null;
        while (!reader.IsAtEnd)
        {
            switch ((SetupOption)reader.ReadKey())
            {
                case SetupOption.Path:
                    path = Encoding.UTF8.GetString(reader.ReadBytes());
                    break;
                case SetupOption.Authority:
                    authority = Encoding.UTF8.GetString(reader.ReadBytes());
                    break;
                case var unknown:
                    reader.SkipValue((ulong)unknown);
                    break;
            }
        }

        return new(authority, path);
    }

    /// <summary>Checks what a client sent against RFC 3986, appendix A, and returns the address. Without an authority, that's null.</summary>
    public Uri? ReadAddress()
    {
        if (Authority is not null && !AuthorityFormat.IsMatch(Authority))
        {
            throw new SessionException(SessionError.MalformedAuthority, "The client sent an authority that can't be part of a URI.");
        }

        if (Path is not null && !PathFormat.IsMatch(Path))
        {
            throw new SessionException(SessionError.MalformedPath, "The client sent a path that can't be part of a URI.");
        }

        // The port can be empty, which means the same as none.
        return Authority is null ? null : ClientAddress.Read("moqt", Authority.TrimEnd(':'), Path ?? "")
            ?? throw new SessionException(SessionError.InvalidAuthority, "The client sent an authority that no server can have.");
    }

    private static void WriteOption(MessageWriter writer, SetupOption option, string? value)
    {
        if (value is not null)
        {
            writer.WriteKey((ulong)option);
            writer.WriteString(value);
        }
    }
}
