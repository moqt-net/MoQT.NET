using System.Text;

namespace MoQT.NET.Tests;

// Drafts 18 and 22, section "Track Naming".
public class TrackNameTests
{
    // The example of the section "Representing Namespace and Track Names".
    [Fact]
    public void A_name_is_sent_as_its_fields_and_shown_as_text()
    {
        var name = new TrackName(["example.net", "team2", "project_x"], "report");
        var writer = new MessageWriter();

        name.Write(writer);

        Assert.Equal("example.2enet-team2-project_x--report", name.ToString());
        Assert.Equal("\u0003\u000bexample.net\u0005team2\u0009project_x\u0006report", Encoding.UTF8.GetString(writer.Written));
        Assert.Equal(name, Read(writer.Written.ToArray()));
    }

    // An application that publishes tracks finds out from this which one it was asked for.
    [Theory]
    [InlineData("live,room-1", "chat")]
    [InlineData("caf\u00e9", "")]
    [InlineData("", "a--b.c")]
    public void The_parts_of_a_name_can_be_read_back(string fields, string name)
    {
        string[] space = fields.Split(',', StringSplitOptions.RemoveEmptyEntries);

        var track = new TrackName(space, name);

        Assert.Equal(space, track.Namespace);
        Assert.Equal(name, track.Name);
    }

    // "between 0 and 32 Track Namespace Fields" and a name that's "possibly empty", all of any bytes.
    [Theory]
    [InlineData("0000", "--")]
    [InlineData("0102ff0002002d", ".ff.00--.00.2d")]
    [InlineData("0201610162" + "00", "a-b--")]
    [InlineData("80010161" + "00", "a--")] // The number of fields takes two bytes where one would do.
    public void A_name_can_hold_any_bytes(string bytes, string text)
    {
        TrackName name = Read(Convert.FromHexString(bytes));
        var writer = new MessageWriter();

        name.Write(writer);

        Assert.Equal(text, name.ToString());
        Assert.Equal(name, Read(writer.Written.ToArray()));
    }

    // At most 32 fields, none of them empty, and 4,096 bytes in all with the name.
    [Theory]
    [InlineData(32, 1, 0, null)]
    [InlineData(33, 1, 0, 0x302ul)]
    [InlineData(1, 0, 1, 0x302ul)]
    [InlineData(2, 1024, 2048, null)]
    [InlineData(2, 1024, 2049, 0x401ul)]
    [InlineData(1, 4097, 0, 0x401ul)]
    public void Names_have_limits(int fields, int fieldLength, int nameLength, ulong? code)
    {
        string[] space = [.. Enumerable.Repeat(new string('a', fieldLength), fields)];
        string name = new('b', nameLength);
        var writer = new MessageWriter();
        writer.WriteNumber((ulong)fields);
        foreach (string text in space.Append(name))
        {
            writer.WriteString(text);
        }

        Exception? created = Record.Exception(() => _ = new TrackName(space, name));
        Exception? read = Record.Exception(() => _ = Read(writer.Written.ToArray()));

        Assert.Equal(code is null ? null : typeof(ArgumentException), created?.GetType());
        Assert.Equal(code, (read as SessionException)?.ErrorCode);
    }

    [Fact]
    public void Random_bytes_are_read_or_break_a_rule()
    {
        var random = new Random(22);
        for (int i = 0; i < 20_000; i++)
        {
            byte[] bytes = new byte[random.Next(24)];
            random.NextBytes(bytes);

            if (Record.Exception(() => _ = Read(bytes)) is { } error)
            {
                Assert.InRange(Assert.IsType<SessionException>(error).ErrorCode!.Value, 0x300ul, 0x401ul);
            }
        }
    }

    // Draft 23, section "Track Naming": a received empty name closes the session, but drafts 18 and 22 allow it.
    [Theory]
    [InlineData(18, null)]
    [InlineData(22, null)]
    [InlineData(23, 0x3ul)]
    public void Draft_23_refuses_a_received_empty_track_name(int draft, object? code)
    {
        Exception? error = Record.Exception(() => _ = Read(Convert.FromHexString("01016100"), Drafts.Get(draft)));

        Assert.Equal((ulong?)code, (error as SessionException)?.ErrorCode);
    }

    private static TrackName Read(byte[] bytes, MoqtDraft? draft = null)
    {
        var reader = new MessageReader(bytes);
        return TrackName.Read(ref reader, draft);
    }
}
