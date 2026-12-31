using System.Globalization;
using MoQT.NET;

namespace Bench;

/// <summary>What the command line says, as pairs like "--size 160".</summary>
internal sealed class Arguments(string[] args)
{
    private readonly Dictionary<string, string> _values = args.Skip(1).Chunk(2).ToDictionary(pair => pair[0].TrimStart('-'), pair => pair[1]);

    public bool IsPublisher { get; } = args[0] == "pub";

    /// <summary>Whether to connect over WebTransport rather than plain QUIC. The publisher takes both.</summary>
    public bool IsWebTransport => _values["transport"] == "webtransport";

    /// <summary>Whether each object goes in a datagram rather than in the stream of its group.</summary>
    public bool UsesDatagrams => _values["datagrams"] == "1";

    public string this[string name] => _values[name];

    public int Number(string name) => int.Parse(_values[name], CultureInfo.InvariantCulture);

    public double Rate => double.Parse(_values["rate"], CultureInfo.InvariantCulture);

    /// <summary>One of the settings that keep the library's default if they're left out.</summary>
    public int Number(string name, int usual) => _values.ContainsKey(name) ? Number(name) : usual;

    /// <summary>CUBIC or BBR, or the library's default if it's left out.</summary>
    public CongestionControl Congestion(CongestionControl usual) =>
        _values.TryGetValue("congestion", out string? name) ? Enum.Parse<CongestionControl>(name, ignoreCase: true) : usual;
}
