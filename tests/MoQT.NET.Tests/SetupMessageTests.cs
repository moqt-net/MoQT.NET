using System.Text;

namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "SETUP". The options are PATH 0x01, AUTHORITY 0x05 and MOQT_IMPLEMENTATION 0x07.
public class SetupMessageTests
{
    [Fact]
    public void A_client_sends_the_authority_and_path_of_its_uri()
    {
        var writer = new MessageWriter();

        new SetupMessage(Authority: "a.example:4443", Path: "/live?x=1").Write(writer);

        Assert.Equal(
            "af000025" + "0109" + Hex("/live?x=1") + "040e" + Hex("a.example:4443") + "0208" + Hex("MoQT.NET"),
            Convert.ToHexStringLower(writer.Written));
        Assert.Equal(new SetupMessage(Authority: "a.example:4443", Path: "/live?x=1"), SetupMessage.Read(writer.Written[4..]));
    }

    [Fact]
    public void A_server_sends_neither()
    {
        var writer = new MessageWriter();

        new SetupMessage().Write(writer);

        Assert.Equal("af00000a" + "0708" + Hex("MoQT.NET"), Convert.ToHexStringLower(writer.Written));
    }

    // "Receivers MUST ignore unrecognized Setup Options" and "MUST allow duplicates of unknown Setup Options".
    [Fact]
    public void Unknown_options_are_ignored()
    {
        var read = SetupMessage.Read(Convert.FromHexString("01022f61" + "038025" + "000a" + "0501ff" + "0000" + "8f5700"));

        Assert.Equal(new SetupMessage(Path: "/a"), read);
    }

    [Fact]
    public void An_empty_option_is_not_a_missing_one() =>
        Assert.Equal(new SetupMessage(Path: ""), SetupMessage.Read([0x01, 0x00]));

    [Fact]
    public void Reading_and_writing_allocate_nothing()
    {
        var writer = new MessageWriter();
        new SetupMessage().Write(writer);
        long before = GC.GetAllocatedBytesForCurrentThread();

        for (int i = 0; i < 1000; i++)
        {
            writer.Clear();
            new SetupMessage().Write(writer);
            _ = SetupMessage.Read(writer.Written[4..]);
        }

        Allocations.AssertNoneSince(before);
    }

    [Fact]
    public void Random_bytes_are_read_or_break_a_rule()
    {
        var random = new Random(22);
        for (int i = 0; i < 20_000; i++)
        {
            byte[] body = new byte[random.Next(24)];
            random.NextBytes(body);

            if (Record.Exception(() => _ = SetupMessage.Read(body)) is { } error)
            {
                Assert.InRange(Assert.IsType<SessionException>(error).ErrorCode!.Value, 0x300ul, 0x401ul);
            }
        }
    }

    // Sections "AUTHORITY" and "PATH" follow RFC 3986, which only has ASCII characters.
    [Theory]
    [InlineData("moqt://example.com", "example.com", "/")]
    [InlineData("moqt://example.com:443/a?b=1#c", "example.com:443", "/a?b=1")]
    [InlineData("moqt://m\u00fcnchen.example:4443/\u00fc", "xn--mnchen-3ya.example:4443", "/%C3%BC")]
    [InlineData("moqt://[::1]:4443", "[::1]:4443", "/")]
    [InlineData("https://example.com/a", "example.com", "/a")]
    [InlineData("https://example.com:4443", "example.com:4443", "/")]
    [InlineData("moqt://192.0.2.1", "192.0.2.1", "/")]
    public void A_client_sends_the_parts_of_a_uri(string uri, string authority, string path)
    {
        var setup = SetupMessage.For(new Uri(uri));

        Assert.Equal(new(authority, path), setup);
        Assert.Equal(authority, setup.ReadAddress()!.Authority);
    }

    private static string Hex(string text) => Convert.ToHexStringLower(Encoding.UTF8.GetBytes(text));
}
