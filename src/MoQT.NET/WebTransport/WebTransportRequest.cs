using System.Buffers;
using System.Diagnostics.CodeAnalysis;

namespace MoQT.NET.WebTransport;

/// <summary>A client's request for a session.</summary>
/// <param name="Address">What it asks for.</param>
/// <param name="Origin">The website whose page asks, like https://example.com. Null if it isn't a page.</param>
/// <param name="Protocols">The names of the protocols that the client offers, each in quotes.</param>
internal sealed record WebTransportRequest(Uri Address, string? Origin, IReadOnlyList<string> Protocols)
{
    // RFC 9110, section 5.6.2, "Tokens", without the upper case.
    private static readonly SearchValues<char> s_nameCharacters = SearchValues.Create("!#$%&'*+-.^_`|~0123456789abcdefghijklmnopqrstuvwxyz");

    /// <summary>Returns null if the client asks for something else.</summary>
    /// <exception cref="HttpException">The request is malformed.</exception>
    public static WebTransportRequest? Read(IEnumerable<(string Name, string Value)> headers)
    {
        ILookup<string, string> all = headers.ToLookup(header => header.Name, header => header.Value);
        bool isStart = true;
        foreach ((string name, string value) in headers)
        {
            // RFC 9114, section 4.3, "HTTP Control Data", and RFC 9220, section 3, which adds the protocol.
            bool isControl = name.StartsWith(':');
            bool isValid = isControl
                ? isStart && all[name].Count() == 1 && name is ":method" or ":scheme" or ":authority" or ":path" or ":protocol"
                : !name.AsSpan().ContainsAnyExcept(s_nameCharacters);
            ThrowIfMalformed(!isValid || value.AsSpan().ContainsAny('\0', '\r', '\n'));
            isStart = isControl;
        }

        // The application gets these, and they can get into a log.
        string[] visible = [":authority", ":path", "origin", "wt-available-protocols"];
        bool isPrintable = !visible.SelectMany(name => all[name]).Any(value => value.AsSpan().ContainsAnyExceptInRange(' ', '~'));
        ThrowIfMalformed(!isPrintable || all["origin"].Count() > 1 || !all.Contains(":method"));
        if (!all[":method"].Contains("CONNECT") || !all[":protocol"].Contains("webtransport"))
        {
            return null;
        }

        // RFC 9114, section 4.3.1: a request with an address has to have all of its parts, and no name of a user.
        Uri? address = ClientAddress.Read("https", all[":authority"].FirstOrDefault(""), all[":path"].FirstOrDefault(""));
        ThrowIfMalformed(!all[":scheme"].Contains("https") || address is not { UserInfo: "", AbsolutePath: ['/', ..] });
        IEnumerable<string> protocols = all["wt-available-protocols"].SelectMany(value => value.Split(',')).Select(protocol => protocol.Split(';')[0].Trim());
        return new(address, all["origin"].SingleOrDefault(), [.. protocols]);
    }

    private static void ThrowIfMalformed([DoesNotReturnIf(true)] bool isMalformed)
    {
        if (isMalformed)
        {
            throw new HttpException(HttpError.MessageError, "The client sent a malformed request.");
        }
    }
}
