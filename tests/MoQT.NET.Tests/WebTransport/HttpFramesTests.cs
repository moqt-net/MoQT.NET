using MoQT.NET.WebTransport;

namespace MoQT.NET.Tests.WebTransport;

// RFC 9114, "HTTP/3", unless a test names something else.
public class HttpFramesTests
{
    private const string Unknown = "21" + "02" + "aaaa"; // Section 7.2.8 keeps this type, so that nobody relies on knowing all of them.
    private const int MaxLength = 100;

    // RFC 9000, appendix A.1, "Sample Variable-Length Integer Decoding", and the limits of each length.
    [Theory]
    [InlineData("c2197c5eff14e88c", 151_288_809_941_952_652)]
    [InlineData("9d7f3e7d", 494_878_333)]
    [InlineData("7bbd", 15_293)]
    [InlineData("25", 37)]
    [InlineData("3f", 63)]
    [InlineData("4040", 64)]
    [InlineData("7fff", 16_383)]
    [InlineData("80004000", 16_384)]
    [InlineData("bfffffff", 1_073_741_823)]
    [InlineData("c000000040000000", 1_073_741_824)]
    [InlineData("ffffffffffffffff", 4_611_686_018_427_387_903)]
    public async Task Numbers_have_one_to_eight_bytes(string bytes, ulong number)
    {
        byte[] written = new byte[HttpNumber.MaxLength];

        Assert.Equal(bytes, Convert.ToHexStringLower(written.AsSpan(0, HttpNumber.Write(written, number))));
        Assert.Equal(number, await Read(bytes).ReadNumberAsync());
    }

    [Fact]
    public async Task A_number_can_have_more_bytes_than_it_needs() => Assert.Equal(37ul, await Read("4025").ReadNumberAsync());

    [Fact]
    public async Task Reading_leaves_the_rest_of_a_stream_to_others()
    {
        var stream = new TestStream(Convert.FromHexString("4041" + "00" + "aabb"), atATime: 100);
        byte[] rest = new byte[10];

        Assert.Equal((HttpFrameType.WebTransportStream, 0ul), await new HttpReader(stream.ReadAsync).ReadFrameAsync(startsStream: true));
        Assert.Equal(2, await stream.ReadAsync(rest));
    }

    // What Chrome 159, Firefox 162 and Safari 27.2 sent. Chrome's setting 0xda3f73cad732260 means nothing, and neither does the frame after the settings.
    [Theory]
    [InlineData("0425" + "018001000006800040000740643301" + "80ffd27701" + "ab60374201" + "c00000014da3f73cad732260" + "c0000000ccb04c9500", 7)]
    [InlineData("0415" + "018001000007" + "14" + "ab60374201" + "80ffd27701" + "3301" + "0801", 6)]
    [InlineData("0430" + "017fff" + "074064" + "3301" + "c00000057755cf22a81e8ff6" + "c0000000c671706a01" + "94e9cd2901" + "6b6180800000" + "6b644064" + "6b654064", 9)]
    public async Task The_settings_of_browsers_can_be_read(string bytes, int count)
    {
        HttpReader reader = Read(bytes);

        IReadOnlyDictionary<HttpSetting, ulong> settings = await HttpControlStream.ReadSettingsAsync(reader, MaxLength);

        Assert.Equal(count, settings.Count);
        Assert.Equal(1ul, settings[HttpSetting.Datagram]);
        Assert.Equal(1ul, settings.GetValueOrDefault(HttpSetting.WebTransport02) + settings.GetValueOrDefault(HttpSetting.WebTransport07));
        await AssertFailsAsync(nameof(HttpError.ClosedCriticalStream), () => HttpControlStream.ReadRestAsync(reader)); // It ended too soon, but without another error.
    }

    // Sections 7.2.4, "SETTINGS", and 7.2.4.1, "Defined SETTINGS Parameters".
    [Theory]
    [InlineData("", nameof(HttpError.MissingSettings))]
    [InlineData(Unknown + "0400", nameof(HttpError.MissingSettings))]
    [InlineData("0404" + "3301" + "3301", nameof(HttpError.SettingsError))]
    [InlineData("0402" + "0201", nameof(HttpError.SettingsError))]
    [InlineData("0402" + "0501", nameof(HttpError.SettingsError))]
    [InlineData("0401" + "33", nameof(HttpError.FrameError))]
    [InlineData("0402" + "3340" + "01", nameof(HttpError.FrameError))]
    [InlineData("0402" + "33", nameof(HttpError.FrameError))]
    [InlineData("044065", nameof(HttpError.ExcessiveLoad))]
    public async Task Wrong_settings_end_the_connection(string bytes, string error) =>
        await AssertFailsAsync(error, () => HttpControlStream.ReadSettingsAsync(Read(bytes), MaxLength));

    // Section 6.2.1, "Control Streams", and which frames can be there.
    [Theory]
    [InlineData(Unknown + "070100" + "0d0108", nameof(HttpError.ClosedCriticalStream))]
    [InlineData("0400", nameof(HttpError.FrameUnexpected))]
    [InlineData("0000", nameof(HttpError.FrameUnexpected))]
    [InlineData("0100", nameof(HttpError.FrameUnexpected))]
    [InlineData("0500", nameof(HttpError.FrameUnexpected))]
    [InlineData("0200", nameof(HttpError.FrameUnexpected))] // From HTTP/2, like the next ones.
    [InlineData("0600", nameof(HttpError.FrameUnexpected))]
    [InlineData("0800", nameof(HttpError.FrameUnexpected))]
    [InlineData("0900", nameof(HttpError.FrameUnexpected))]
    [InlineData("030100", nameof(HttpError.IdError))]
    [InlineData("404100", nameof(HttpError.FrameError))]
    [InlineData("2102" + "00", nameof(HttpError.FrameError))]
    [InlineData("21", nameof(HttpError.FrameError))]
    [InlineData("21" + "40", nameof(HttpError.FrameError))]
    public async Task The_control_stream_lasts_as_long_as_the_connection(string bytes, string error) =>
        await AssertFailsAsync(error, () => HttpControlStream.ReadRestAsync(Read(bytes)));

    [Fact]
    public void Settings_are_a_frame() =>
        Assert.Equal("0407" + "3301" + "ab60374201", Convert.ToHexStringLower(HttpWriter.WriteSettings((HttpSetting.Datagram, 1ul), (HttpSetting.WebTransport02, 1ul))));

    internal static HttpReader Read(string bytes) => new(new TestStream(Convert.FromHexString(bytes), atATime: 3).ReadAsync);

    internal static async Task AssertFailsAsync(string error, Func<Task> read) => Assert.Equal(error, (await Assert.ThrowsAsync<HttpException>(read)).Error.ToString());
}
