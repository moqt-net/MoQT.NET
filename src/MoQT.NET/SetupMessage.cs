using System.Text;
using System.Text.RegularExpressions;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "SETUP": the first message that each side sends.</summary>
/// <param name="Authority">The host and port of the URI that a client connects to. Null if it wasn't sent.</param>
/// <param name="Path">The path and query of that URI. Null if it wasn't sent.</param>
internal readonly partial record struct SetupMessage(string? Authority = null, string? Path = null)
{
    public const ulong Type = 0x2F00;

    private const ulong PathOption = 0x1;
    private const ulong AuthorityOption = 0x5;
    private const ulong ImplementationOption = 0x7;
    private const string UriName = "[A-Za-z0-9_.~!$&'()*+,;=-]|%[0-9A-Fa-f]{2}";

    [GeneratedRegex($@"^(({UriName}|:)*@)?(\[[0-9A-Fa-f:.]+\]|({UriName})+)(:[0-9]*)?\z", RegexOptions.ExplicitCapture)]
    private static partial Regex AuthorityFormat { get; }

    [GeneratedRegex($@"^(/({UriName}|[:@/])*)?(\?({UriName}|[:@/?])*)?\z", RegexOptions.ExplicitCapture)]
    private static partial Regex PathFormat { get; }

    public void Write(MessageWriter writer)
    {
        writer.Begin(Type);
        WriteOption(writer, PathOption, Path);
        WriteOption(writer, AuthorityOption, Authority);
        WriteOption(writer, ImplementationOption, "MoQT.NET");
        writer.End();
    }

    /// <summary>Reads the body, and passes over the options that aren't known here.</summary>
    public static SetupMessage Read(ReadOnlySpan<byte> body)
    {
        var reader = new MessageReader(body);
        string? path = null;
        string? authority = null;
        while (!reader.IsAtEnd)
        {
            switch (reader.ReadKey())
            {
                case PathOption:
                    path = Encoding.UTF8.GetString(reader.ReadBytes());
                    break;
                case AuthorityOption:
                    authority = Encoding.UTF8.GetString(reader.ReadBytes());
                    break;
                case var unknown:
                    reader.SkipValue(unknown);
                    break;
            }
        }

        return new(authority, path);
    }

    /// <summary>Checks what a client sent against RFC 3986, appendix A. The host can't be empty.</summary>
    public void ThrowIfMalformed()
    {
        if (Authority is not null && !AuthorityFormat.IsMatch(Authority))
        {
            throw new MoqtException(SessionError.MalformedAuthority, "The client sent an authority that can't be part of a URI.");
        }

        if (Path is not null && !PathFormat.IsMatch(Path))
        {
            throw new MoqtException(SessionError.MalformedPath, "The client sent a path that can't be part of a URI.");
        }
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
