using System.Globalization;

namespace Bench;

/// <summary>What the command line says, as pairs like "--size 160".</summary>
internal sealed class Arguments(string[] args)
{
    private readonly Dictionary<string, string> _values = args.Skip(1).Chunk(2).ToDictionary(pair => pair[0].TrimStart('-'), pair => pair[1]);

    public bool IsPublisher { get; } = args[0] == "pub";

    public string this[string name] => _values[name];

    public int Number(string name) => int.Parse(_values[name], CultureInfo.InvariantCulture);

    public double Rate => double.Parse(_values["rate"], CultureInfo.InvariantCulture);

    /// <summary>An option that only the MoQT.NET program has, which keeps the library's default if it's left out.</summary>
    public int Number(string name, int usual) => _values.ContainsKey(name) ? Number(name) : usual;
}
