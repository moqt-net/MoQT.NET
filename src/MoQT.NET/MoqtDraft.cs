using System.Text;

namespace MoQT.NET;

/// <summary>
/// What is different between the drafts of draft-ietf-moq-transport that this library speaks. Each has a class of its own,
/// and a connection picks one when it opens. What the drafts have in common isn't here.
/// </summary>
internal abstract class MoqtDraft
{
    public static readonly MoqtDraft Draft18 = new MoqtDraft18();
    public static readonly MoqtDraft Draft22 = new MoqtDraft22();

    private readonly byte[] _alpn;

    protected MoqtDraft(int number)
    {
        Number = number;
        byte[] alpn = Encoding.ASCII.GetBytes($"moqt-{number}");
        _alpn = GC.AllocateUninitializedArray<byte>(alpn.Length, pinned: true);
        alpn.CopyTo(_alpn, 0);
    }

    public int Number { get; }

    /// <summary>The name that both sides use to agree on a draft while connecting. It stays at one address.</summary>
    public ReadOnlySpan<byte> Alpn => _alpn;

    public static MoqtDraft FromAlpn(ReadOnlySpan<byte> alpn) => alpn.SequenceEqual(Draft22.Alpn) ? Draft22 : Draft18;

    /// <summary>Whether a GOAWAY for the whole session ends with a request ID.</summary>
    public virtual bool HasRequestIdInGoaway => false;

    /// <summary>Whether a track can only have one subscription at a time in each direction.</summary>
    public virtual bool HasOneSubscriptionPerTrack => false;

    /// <summary>Whether the first object of a subgroup can have delivery timeouts of its own.</summary>
    public virtual bool HasTimeoutsOnObjects => false;

    /// <summary>Goes on from a request's ID to the track or namespace that it names. Returns false if it names none.</summary>
    public virtual bool SkipToName(ulong requestType, ref MessageReader reader) => true;

    /// <summary>Fails if the draft has no such filter.</summary>
    public abstract void WriteFilter(MessageWriter writer, LocationFilter filter);

    public abstract LocationFilter ReadFilter(ref MessageReader reader);

    /// <summary>The types of the parameters that a message can have.</summary>
    public abstract ReadOnlySpan<ParameterType> ParametersOf(ParameterScope scope);

    /// <summary>Says which parameters decide how an offered track is sent: those of the offer or those of the answer.</summary>
    public abstract MessageParameters ChooseWishes(MessageParameters offer, MessageParameters answer);

    public override string ToString() => $"Draft{Number}";

    protected static SessionException UnknownFilter(ulong type) => new(SessionError.ProtocolViolation, $"A filter has the unknown type {type}.");
}
