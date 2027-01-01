using System.Text;

namespace MoQT.NET;

/// <summary>
/// What is different between the drafts of draft-ietf-moq-transport that this library speaks. Each has a class of its own,
/// and a connection picks one when it opens. What the drafts have in common isn't here.
/// </summary>
public abstract class MoqtDraft
{
    private readonly byte[] _alpn;

    private protected MoqtDraft(int number)
    {
        Number = number;
        byte[] alpn = Encoding.ASCII.GetBytes($"moqt-{number}");
        _alpn = GC.AllocateUninitializedArray<byte>(alpn.Length, pinned: true);
        alpn.CopyTo(_alpn, 0);
    }

    /// <summary>draft-ietf-moq-transport-18.</summary>
    public static MoqtDraft Draft18 { get; } = new MoqtDraft18();

    /// <summary>draft-ietf-moq-transport-22.</summary>
    public static MoqtDraft Draft22 { get; } = new MoqtDraft22();

    /// <summary>draft-ietf-moq-transport-23.</summary>
    public static MoqtDraft Draft23 { get; } = new MoqtDraft23();

    /// <summary>The draft's number, like 22.</summary>
    public int Number { get; }

    /// <summary>The name that both sides use to agree on a draft while connecting. It stays at one address.</summary>
    internal ReadOnlySpan<byte> Alpn => _alpn;

    /// <summary>Returns null for a name that isn't one of a draft.</summary>
    internal static MoqtDraft? FromAlpn(ReadOnlySpan<byte> alpn) =>
        alpn.SequenceEqual(Draft23.Alpn) ? Draft23 : alpn.SequenceEqual(Draft22.Alpn) ? Draft22 : alpn.SequenceEqual(Draft18.Alpn) ? Draft18 : null;

    /// <summary>Whether a GOAWAY for the whole session ends with a request ID.</summary>
    internal virtual bool HasRequestIdInGoaway => false;

    /// <summary>Whether a control message's length is a variable-length integer rather than 16 bits.</summary>
    internal virtual bool HasVariableControlMessageLength => false;

    /// <summary>Whether a track's name has to have at least one byte.</summary>
    internal virtual bool ForbidsEmptyTrackName => false;

    /// <summary>Whether only the receiver of a request may send a GOAWAY on its request stream.</summary>
    internal virtual bool ForbidsGoawayToRequestReceiver => false;

    /// <summary>Draft 23, section "Error Details": a REQUEST_ERROR ends in key-value error details, not a bare redirect.</summary>
    internal virtual bool HasErrorDetails => false;

    /// <summary>The parameter that says whether a subscription is paused. Draft 23 renames FORWARD (0x10) to PAUSED (0x11) and flips its meaning.</summary>
    internal virtual ParameterType PauseParameter => ParameterType.Forward;

    /// <summary>Whether FILL_PARAMETERS carries a count of parameters (draft 23) rather than a length in bytes (drafts 18 and 22).</summary>
    internal virtual bool HasCountedFillParameters => false;

    /// <summary>Whether a FETCH can ask for what a subscription has missed.</summary>
    internal virtual bool HasJoiningFetch => false;

    /// <summary>Whether a fetch stream can say where a group or the track ends. In such a draft, its numbers also count from the next possible one.</summary>
    internal virtual bool HasEndsInFetch => false;

    /// <summary>Whether a track can only have one subscription at a time in each direction.</summary>
    internal virtual bool HasOneSubscriptionPerTrack => false;

    /// <summary>Whether a session can't ask for namespaces twice, not even if one prefix is only a part of the other.</summary>
    internal virtual bool ForbidsNamespaceOverlap => true;

    /// <summary>Whether whoever made a request about namespaces cancels it by ending its side of the stream. Otherwise, it can only reset it.</summary>
    internal virtual bool EndCancelsNamespaceRequest => false;

    /// <summary>Whether NAMESPACE has parameters.</summary>
    internal virtual bool HasParametersInNamespace => false;

    /// <summary>Whether the first object of a subgroup can have delivery timeouts of its own.</summary>
    internal virtual bool HasTimeoutsOnObjects => false;

    /// <summary>Whether a subscriber can say how it wants an offered track when it accepts that. Otherwise, it changes the subscription afterwards.</summary>
    internal virtual bool HasWishesInPublishOk => false;

    /// <summary>Turns the exact reason for closing a session into the one that the draft has.</summary>
    internal virtual SessionError ToKnown(SessionError error) => error >= SessionError.InvalidStreamHeader ? SessionError.ProtocolViolation : error;

    /// <summary>Goes on from a request's ID to the track or namespace that it names. Returns false if it names none.</summary>
    internal virtual bool SkipToName(ulong requestType, ref MessageReader reader) => true;

    /// <summary>Fails if the draft has no such filter.</summary>
    internal abstract void WriteFilter(MessageWriter writer, LocationFilter filter);

    internal abstract LocationFilter ReadFilter(ref MessageReader reader);

    /// <summary>The types of the parameters that a message can have.</summary>
    internal abstract ReadOnlySpan<ParameterType> ParametersOf(ParameterScope scope);

    /// <summary>Says which parameters decide how an offered track is sent: those of the offer or those of the answer.</summary>
    internal abstract MessageParameters ChooseWishes(MessageParameters offer, MessageParameters answer);

    /// <summary>The draft's name, like Draft22.</summary>
    public override string ToString() => $"Draft{Number}";

    private protected static SessionException UnknownFilter(ulong type) => new(SessionError.InvalidParameter, $"A filter has the unknown type {type}.");
}
