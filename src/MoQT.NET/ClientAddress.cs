namespace MoQT.NET;

/// <summary>Reads the address that a client asks for.</summary>
internal static class ClientAddress
{
    // A token in the query has to arrive as it was sent.
    private static readonly UriCreationOptions s_unchanged = new() { DangerousDisablePathAndQueryCanonicalization = true };

    /// <summary>Returns null if the parts don't make an address.</summary>
    public static Uri? Read(string scheme, string authority, string path) =>
        Uri.TryCreate($"{scheme}://{authority}{path}", s_unchanged, out Uri? address) && address.PathAndQuery == path ? address : null;
}
