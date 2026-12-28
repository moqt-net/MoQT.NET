namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "SETUP": the options that this library uses.</summary>
internal enum SetupOption : ulong
{
    Path = 0x01,
    Authority = 0x05,
    Implementation = 0x07,
}
