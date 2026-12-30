namespace MoQT.NET;

internal sealed class MoqtDraft23 : MoqtDraft22
{
    public MoqtDraft23()
        : base(23)
    {
    }

    // Section "Control Messages": the length of a control message is a variable-length integer.
    internal override bool HasVariableControlMessageLength => true;

    // Section "Track Naming": "Each Track Name MUST contain at least one byte."
    internal override bool ForbidsEmptyTrackName => true;

    // Section "GOAWAY": "Only the receiver of a request can send GOAWAY on its request stream."
    internal override bool ForbidsGoawayToRequestReceiver => true;
}
