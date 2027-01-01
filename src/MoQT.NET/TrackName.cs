using System.Text;

namespace MoQT.NET;

/// <summary>
/// Drafts 18, 22 and 23, section "Track Naming": a namespace of up to 32 fields, and the track's name in it. All of them can hold any bytes.
/// They're kept as the text that the drafts recommend for logs, like "live-room1--audio". Each name has only one such text.
/// </summary>
public sealed record TrackName
{
    private const int MaxFields = 32;
    private const int MaxLength = 4096;

    private readonly string _text;

    /// <param name="namespaceFields">The fields of the namespace, which can't be empty.</param>
    /// <param name="name">The track's name in it, which can be empty, except on draft 23.</param>
    public TrackName(string[] namespaceFields, string name)
        : this(Array.ConvertAll(namespaceFields, Encoding.UTF8.GetBytes), Encoding.UTF8.GetBytes(name))
    {
    }

    private TrackName(byte[][] fields, byte[] name)
    {
        if (!IsNamespace(fields) || fields.Sum(field => field.Length) + name.Length > MaxLength)
        {
            throw new ArgumentException($"A track name has at most {MaxFields} fields, none of them empty, and {MaxLength} bytes.");
        }

        _text = $"{string.Join('-', fields.Select(ToText))}--{ToText(name)}";
    }

    /// <summary>The fields of the namespace. Bytes that aren't UTF-8 come out as the character for unknown ones.</summary>
    public IReadOnlyList<string> Namespace => Array.ConvertAll(Fields, FromText);

    /// <summary>The track's name in the namespace.</summary>
    public string Name => FromText(LastPart);

    private int End => _text.LastIndexOf("--", StringComparison.Ordinal);

    private string[] Fields => _text[..End].Split('-', StringSplitOptions.RemoveEmptyEntries);

    private string LastPart => _text[(End + 2)..];

    /// <summary>Whether the track's name has no bytes, which draft 23 doesn't allow.</summary>
    internal bool HasEmptyName => LastPart.Length == 0;

    /// <summary>The name as text, in which a byte that isn't a letter, a digit or _ is a dot and two hex digits.</summary>
    public override string ToString() => _text;

    /// <summary>
    /// Section "Session-Level Tracks and Namespaces": the first field is ".session", which applications can't use.
    /// What comes next in the message has to be a track or a namespace.
    /// </summary>
    internal static bool IsSessionLevel(MessageReader reader) => reader.ReadNumber() > 0 && reader.ReadBytes().SequenceEqual(".session"u8);

    /// <summary>Whether the namespace has the one of <paramref name="prefix"/> or starts with its fields.</summary>
    internal bool IsIn(TrackName prefix) => prefix.End == 0 || $"{_text[..End]}-".StartsWith($"{prefix._text[..prefix.End]}-", StringComparison.Ordinal);

    /// <summary>Section "Session-Level Tracks and Namespaces": applications can't publish them.</summary>
    internal void ThrowIfSessionLevel(string parameter)
    {
        if (Namespace is [".session", ..])
        {
            throw new ArgumentException("Applications can't publish under the namespace .session.", parameter);
        }
    }

    internal static TrackName Read(ref MessageReader reader, MoqtDraft? draft = null)
    {
        TrackName track = Create(ReadFields(ref reader), reader.ReadBytes());
        if (draft?.ForbidsEmptyTrackName == true && track.HasEmptyName) // Section "Track Naming".
        {
            throw new SessionException(SessionError.ProtocolViolation, "Draft 23 doesn't allow an empty track name.");
        }

        return track;
    }

    /// <summary>Reads a namespace alone, as the name of a track without a name.</summary>
    /// <param name="reader">Has the namespace, or what comes after the fields of <paramref name="prefix"/>.</param>
    /// <param name="prefix">What it starts with, if that was left out.</param>
    internal static TrackName ReadNamespace(ref MessageReader reader, TrackName? prefix = null) =>
        Create([.. Array.ConvertAll(prefix?.Fields ?? [], ToBytes), .. ReadFields(ref reader)], []);

    internal void Write(MessageWriter writer)
    {
        WriteNamespace(writer);
        writer.WriteBytes(ToBytes(LastPart));
    }

    /// <summary>Writes the namespace, or what comes after the fields of <paramref name="prefix"/>.</summary>
    internal void WriteNamespace(MessageWriter writer, TrackName? prefix = null)
    {
        string[] fields = Fields[(prefix?.Fields.Length ?? 0)..];
        writer.WriteNumber((ulong)fields.Length);
        foreach (string field in fields)
        {
            writer.WriteBytes(ToBytes(field));
        }
    }

    private static byte[][] ReadFields(ref MessageReader reader)
    {
        // One field more than allowed is enough to be refused.
        byte[][] fields = new byte[Math.Min(reader.ReadNumber(), MaxFields + 1)][];
        for (int i = 0; i < fields.Length; i++)
        {
            fields[i] = reader.ReadBytes().ToArray();
        }

        return fields;
    }

    private static TrackName Create(byte[][] fields, ReadOnlySpan<byte> name)
    {
        try
        {
            return new(fields, name.ToArray());
        }
        catch (ArgumentException e)
        {
            throw new SessionException(IsNamespace(fields) ? SessionError.FieldLengthExceeded : SessionError.InvalidTrackNamespace, e.Message);
        }
    }

    private static bool IsNamespace(byte[][] fields) => fields.Length <= MaxFields && fields.All(field => field.Length > 0);

    /// <summary>Section "Representing Namespace and Track Names": letters, digits and _ stay, and other bytes become a dot and two hex digits.</summary>
    private static string ToText(byte[] bytes) =>
        string.Concat(bytes.Select(b => char.IsAsciiLetterOrDigit((char)b) || b == '_' ? $"{(char)b}" : $".{b:x2}"));

    private static string FromText(string text) => Encoding.UTF8.GetString(ToBytes(text));

    private static byte[] ToBytes(string text)
    {
        var bytes = new List<byte>(text.Length);
        for (int i = 0; i < text.Length; i++)
        {
            if (text[i] == '.')
            {
                bytes.Add(Convert.ToByte(text.Substring(i + 1, 2), 16));
                i += 2;
            }
            else
            {
                bytes.Add((byte)text[i]);
            }
        }

        return [.. bytes];
    }
}
