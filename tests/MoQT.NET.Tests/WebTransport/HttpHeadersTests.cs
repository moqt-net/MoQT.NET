using MoQT.NET.WebTransport;

namespace MoQT.NET.Tests.WebTransport;

// RFC 9204, "QPACK". Its integers and text come from RFC 7541, "HPACK".
public class HttpHeadersTests
{
    // What Chrome 159, Firefox 162 and Safari 27.2 sent for a page's new WebTransport("https://localhost:.../moq?token=1", { protocols: ["moqt-22", "moqt-18"] }).
    private const string Chrome =
        "0000d7cf508ba0e41d139d09b8cbae09af518a6293f6ff127ea5aa00ff2f00b95d8749c87a3f89f058d360ea4567b13f2f0e4148b782c69b07522b3d895a74a6b6"
        + "5692c1ca900b01315f4b909d29aee30c50720e89ce84dc65e0b2ef2f09f09587dc66a071d055abb0e9390f423f91fe693f64ac217f3f4a7f349fb2560bdfcf";
    private const string Firefox =
        "0000cfd7508ba0e41d139d09b8d05a703f518a6293f6ff127ea5aa00ff2f00b95d8749c87a3f89f058d360ea4567b13f5f50b5d07f66a281b0dae053fafc087ed4ce6aadf2a7979c89c6be"
        + "d4b3bdc0b825c1fda988a4ea76040080010054c26b0b29fcb01704b83fdd5f398b2d4b70ddf45abefb4005df5f10929bd9abfa5242cb40d25fa523b3e94f684c9f2f0e4148b782c69b0752"
        + "2b3d895a74a6b65692c1ca900b810f5f4b909d29aee30c50720e89ce84dc680e38ef2f09f09587dc66a071d055abb0e9390f423f91fe693f64ac217f3f4a7f349fb2560bdfcf2f034148b4"
        + "a549275a42a13f89f058d360ea4567b13f2f034148b4a549275a93c85f85a8eb10f6232f034148b4a549275906497f8640e92ac8324b2eaec31ec327d783b606bf2daec1cd48ff86a8eb10649cbfe7";
    private const string Safari =
        "0000cfd7508ba0e41d139d09b8db6e899f518a6293f6ff127ea5aa00ff2f00b95d8749c87a3f89f058d360ea4567b13f5f4b909d29aee30c50720e89ce84dc69f1"
        + "01df2f09f09587dc66a071d055abb0e9390f423f91fe693f64ac217f3f4a7f349fb2560bdfcf";

    [Theory]
    [InlineData(Chrome, "localhost:37624", "http://localhost:38137")]
    [InlineData(Firefox, "localhost:41461", "http://localhost:40667")]
    [InlineData(Safari, "localhost:55723", "http://localhost:49207")]
    public void The_requests_of_browsers_can_be_read(string bytes, string authority, string origin)
    {
        ILookup<string, string> headers = Read(bytes).ToLookup(header => header.Name, header => header.Value);

        Assert.Equal("CONNECT", Assert.Single(headers[":method"]));
        Assert.Equal("https", Assert.Single(headers[":scheme"]));
        Assert.Equal(authority, Assert.Single(headers[":authority"]));
        Assert.Equal("/moq?token=1", Assert.Single(headers[":path"]));
        Assert.Equal("webtransport", Assert.Single(headers[":protocol"]));
        Assert.Equal(origin, Assert.Single(headers["origin"]));
        Assert.Equal("\"moqt-22\", \"moqt-18\"", Assert.Single(headers["wt-available-protocols"]));
    }

    [Theory]
    [InlineData("0000" + "510b2f696e6465782e68746d6c", ":path", "/index.html")] // The example in appendix B.1.
    [InlineData("0000" + "c1", ":path", "/")]
    [InlineData("0000" + "db", ":status", "404")]
    [InlineData("0000" + "ff00", ":status", "100")] // Number 63 needs a second byte.
    [InlineData("0000" + "ff08", ":status", "500")]
    [InlineData("0000" + "ff1b", "origin", "")]
    [InlineData("0000" + "710141", ":path", "A")] // Not to be put into a table by whoever passes it on.
    [InlineData("0000" + "23616263" + "00", "abc", "")]
    [InlineData("0000" + "33616263" + "0141", "abc", "A")]
    [InlineData("007f8001" + "c1", ":path", "/")] // The base doesn't matter without earlier headers.
    [InlineData("007fffffffffffffffff3f" + "c1", ":path", "/")] // "Integers up to and including 62 bits long".
    public void A_header_can_be_written_in_several_ways(string bytes, string name, string value) =>
        Assert.Equal((name, value), Assert.Single(Read(bytes)));

    [Fact]
    public void Common_headers_without_a_use_here_are_left_out() => Assert.Empty(Read("0000" + "dd" + "5f500141")); // accept: */*, and user-agent: A

    [Theory]
    [InlineData("")]
    [InlineData("00")]
    [InlineData("0100" + "80")] // It refers to an earlier header,
    [InlineData("0000" + "80")] // also without saying so.
    [InlineData("0000" + "10")]
    [InlineData("0000" + "400141")]
    [InlineData("0000" + "000141")]
    [InlineData("0080" + "c1")] // A negative base.
    [InlineData("0000" + "ff24")] // Number 99 of a table that ends with 98.
    [InlineData("0000" + "ff")]
    [InlineData("0000" + "5102" + "41")] // Shorter than it says.
    [InlineData("0000" + "51ffffffffffffffffffff01" + "41")]
    [InlineData("0000" + "5181" + "00")] // Huffman code that ends with a 0.
    public void What_cant_be_read_ends_the_connection(string bytes) =>
        Assert.Equal(HttpError.QpackDecompressionFailed, Assert.Throws<HttpException>(() => Read(bytes)).Error);

    [Theory]
    [InlineData(1)]
    [InlineData(7)]
    [InlineData(126)]
    [InlineData(127)]
    [InlineData(255)]
    [InlineData(20_000)]
    public void What_is_written_can_be_read(int length)
    {
        (string, string)[] headers = [(":status", "200"), (new('a', length), new('b', length)), ("empty", "")];

        Assert.Equal(headers, HttpHeaders.Read(HttpHeaders.Write(headers)));
    }

    // Appendix C.1.2 of RFC 7541: 1337 after 5 bits is 1f9a0a. With 7 bits that's 7f, and then 1210 in groups of 7 bits.
    [Fact]
    public void Long_text_starts_with_its_length() =>
        Assert.StartsWith("0000" + "2161" + "7fba09" + "6262", Convert.ToHexStringLower(HttpHeaders.Write(("a", new('b', 1337)))));

    // Appendix C.4 and C.6 of RFC 7541.
    [Theory]
    [InlineData("f1e3c2e5f23a6ba0ab90f4ff", "www.example.com")]
    [InlineData("d07abe941054d444a8200595040b8166e082a62d1bff", "Mon, 21 Oct 2013 20:13:21 GMT")]
    [InlineData("", "")]
    public void Huffman_code_can_be_read(string bytes, string text) => Assert.Equal(text, HuffmanCode.Decode(Convert.FromHexString(bytes)));

    // Appendix B of RFC 7541 has the longest codes for these.
    [Theory]
    [InlineData("ffc7", "\0")] // 13 bits, 1|11111111|11000, and three ones.
    [InlineData("fffffff3", "\n")] // 30 bits, 11111111|11111111|11111111|111100, and two ones.
    [InlineData("fffffbbf", "\xff")] // 26 bits, 11111111|11111111|11111011|10, and six ones.
    public void Rare_bytes_have_long_codes(string bytes, string text) => Assert.Equal(text, HuffmanCode.Decode(Convert.FromHexString(bytes)));

    // Section 5.2 of RFC 7541: "padding strictly longer than 7 bits", "not corresponding to the most significant bits of the code for the EOS symbol",
    // or "containing the EOS symbol".
    [Theory]
    [InlineData("ff")]
    [InlineData("1fff")]
    [InlineData("18")]
    [InlineData("ffffffff")]
    public void Wrong_huffman_code_is_noticed(string bytes) => Assert.Null(HuffmanCode.Decode(Convert.FromHexString(bytes)));

    private static List<(string Name, string Value)> Read(string bytes) => HttpHeaders.Read(Convert.FromHexString(bytes));
}
