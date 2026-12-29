using MoQT.NET.WebTransport;
using static MoQT.NET.Tests.WebTransport.HttpFramesTests;

namespace MoQT.NET.Tests.WebTransport;

// RFC 9114, "HTTP/3", unless a test names something else.
public class HttpRequestStreamTests
{
    private const string Unknown = "21" + "02" + "aaaa"; // Section 7.2.8 keeps this type, so that nobody relies on knowing all of them.
    private const string Headers = "01" + "03" + "0000c1"; // The path is "/".
    private const int MaxLength = 100;

    // Section 4.1, "HTTP Message Framing".
    [Theory]
    [InlineData(Headers)]
    [InlineData(Unknown + Headers)]
    public async Task A_request_starts_with_its_headers(string bytes) =>
        Assert.Equal([(":path", "/")], await (await RequestAsync(bytes)).ReadHeadersAsync(MaxLength));

    [Fact]
    public async Task A_request_can_end_without_headers() => Assert.Null(await (await RequestAsync(Unknown)).ReadHeadersAsync(MaxLength));

    [Theory]
    [InlineData("0000" + Headers, nameof(HttpError.FrameUnexpected))]
    [InlineData("0400" + Headers, nameof(HttpError.FrameUnexpected))]
    [InlineData("070100" + Headers, nameof(HttpError.FrameUnexpected))]
    [InlineData(Unknown + "404100", nameof(HttpError.FrameError))]
    [InlineData("0103" + "0000", nameof(HttpError.FrameError))]
    [InlineData("014065", nameof(HttpError.ExcessiveLoad))]
    public async Task Wrong_requests_end_the_connection(string bytes, string error)
    {
        HttpRequestStream request = await RequestAsync(bytes);
        await AssertFailsAsync(error, () => request.ReadHeadersAsync(MaxLength));
    }

    // RFC 9297, section 3.2, "The Capsule Protocol", and the WebTransport drafts, section "Session Termination".
    [Theory]
    [InlineData("", null, null)]
    [InlineData("0032c4b3cbfae36ba7b029e90d8595d5ec30fabefaa1d0f49541fd34842d" + "51139d73b08d946df71f88778646f68323e3c2b85267" + "000a" + "68430700000009627965", 9, "bye")] // What Chrome 159 sent, with a capsule that means nothing.
    [InlineData("000a" + "68430700000009627965" + "000101", 9, "bye")]
    [InlineData("0001" + "68" + "0000" + Unknown + "0003" + "430700" + "0006" + "000009627965", 9, "bye")]
    [InlineData("0007" + "68430400000001", 1, "")]
    public async Task The_other_side_can_end_a_session_with_a_reason(string bytes, int? code, string? reason)
    {
        HttpRequestStream request = await RequestAsync(Headers + bytes);
        await request.ReadHeadersAsync(MaxLength);

        (uint Code, string Reason)? close = await request.ReadCloseAsync();
        Assert.Equal((code, reason), ((int?)close?.Code, close?.Reason));
    }

    // Also RFC 9114, section 4.4: after a CONNECT request, "receipt of any other known frame type MUST be treated as a connection error of type H3_FRAME_UNEXPECTED".
    [Theory]
    [InlineData(Headers, nameof(HttpError.FrameUnexpected))]
    [InlineData("0006" + "684303000000", nameof(HttpError.MessageError))] // No room for the code.
    [InlineData("0005" + "6843440500", nameof(HttpError.ExcessiveLoad))] // A reason of 1025 bytes.
    [InlineData("0002" + "6843", nameof(HttpError.FrameError))]
    [InlineData("0004" + "68430400", nameof(HttpError.FrameError))]
    [InlineData("0004" + "684304", nameof(HttpError.FrameError))]
    public async Task Wrong_ends_of_a_session_are_noticed(string bytes, string error)
    {
        HttpRequestStream request = await RequestAsync(Headers + bytes);
        await request.ReadHeadersAsync(MaxLength);

        await AssertFailsAsync(error, () => request.ReadCloseAsync());
    }

    [Theory]
    [InlineData("bye", "bye")]
    [InlineData("", "")]
    [InlineData("é*1000", "é*512")] // Two bytes each, of 1024.
    public async Task What_is_written_can_be_read(string reason, string expected)
    {
        (reason, expected) = (Repeat(reason), Repeat(expected));
        byte[] bytes = [.. HttpWriter.WriteFrame(HttpFrameType.Headers, HttpHeaders.Write((":status", "200"))), .. HttpWriter.WriteClose(0xffffffff, reason)];
        HttpRequestStream request = await RequestAsync(Convert.ToHexString(bytes));

        Assert.Equal([(":status", "200")], await request.ReadHeadersAsync(MaxLength));
        Assert.Equal((0xffffffffu, expected), await request.ReadCloseAsync());

        static string Repeat(string text) => text.Split('*') is [var part, var count] ? string.Concat(Enumerable.Repeat(part, int.Parse(count, null))) : text;
    }

    private static async Task<HttpRequestStream> RequestAsync(string bytes)
    {
        HttpReader reader = Read(bytes);
        return new(reader, (await reader.ReadFrameAsync(startsStream: true))!.Value);
    }
}
