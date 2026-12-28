using System.Text;

namespace MoQT.NET;

/// <summary>
/// Drafts 18 and 22, section "Track Naming": a namespace of up to 32 fields, and the track's name in it. All of them can hold any bytes.
/// They're kept as the text that the drafts recommend for logs, like "live-room1--audio". Each name has only one such text.
/// </summary>
internal readonly record struct TrackName
{
    private const int MaxFields = 32;
    private const int MaxLength = 4096;

    private readonly string _text;

    /// <param name="namespaceFields">The fields of the namespace, which can't be empty.</param>
    /// <param name="name">The track's name in it, which can.</param>
    public TrackName(string[] namespaceFields, string name)
        : this(Array.ConvertAll(namespaceFields, Encoding.UTF8.GetBytes), Encoding.UTF8.GetBytes(name))
    {
    }

    private TrackName(byte[][] fields, byte[] name)
    {
        if (fields.Length > MaxFields || fields.Any(field => field.Length == 0) || fields.Sum(field => field.Length) + name.Length > MaxLength)
        {
            throw new ArgumentException($"A track name has at most {MaxFields} fields, none of them empty, and {MaxLength} bytes.");
        }

        _text = $"{string.Join('-', fields.Select(ToText))}--{ToText(name)}";
    }

    /// <summary>
    /// Section "Session-Level Tracks and Namespaces": the first field is ".session", which applications can't use.
    /// What comes next in the message has to be a track or a namespace.
    /// </summary>
    public static bool IsSessionLevel(MessageReader reader) => reader.ReadNumber() > 0 && reader.ReadBytes().SequenceEqual(".session"u8);

    public static TrackName Read(ref MessageReader reader)
    {
        try
        {
            // One field more than allowed is enough to be refused.
            byte[][] fields = new byte[Math.Min(reader.ReadNumber(), MaxFields + 1)][];
            for (int i = 0; i < fields.Length; i++)
            {
                fields[i] = reader.ReadBytes().ToArray();
            }

            return new(fields, reader.ReadBytes().ToArray());
        }
        catch (ArgumentException e)
        {
            throw new SessionException(SessionError.ProtocolViolation, e.Message);
        }
    }

    public void Write(MessageWriter writer)
    {
        int end = _text.LastIndexOf("--", StringComparison.Ordinal);
        string[] fields = _text[..end].Split('-', StringSplitOptions.RemoveEmptyEntries);
        writer.WriteNumber((ulong)fields.Length);
        foreach (string field in fields.Append(_text[(end + 2)..]))
        {
            writer.WriteBytes(ToBytes(field));
        }
    }

    public override string ToString() => _text;

    /// <summary>Section "Representing Namespace and Track Names": letters, digits and _ stay, and other bytes become a dot and two hex digits.</summary>
    private static string ToText(byte[] bytes) =>
        string.Concat(bytes.Select(b => char.IsAsciiLetterOrDigit((char)b) || b == '_' ? $"{(char)b}" : $".{b:x2}"));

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
