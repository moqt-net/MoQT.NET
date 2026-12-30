namespace MoQT.NET;

internal sealed class MoqtDraft23 : MoqtDraft22
{
    public MoqtDraft23()
        : base(23)
    {
    }

    // Section "Control Messages": the length of a control message is a variable-length integer.
    internal override bool HasVariableControlMessageLength => true;
}
