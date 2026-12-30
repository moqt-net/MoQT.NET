using System.Reflection;

namespace MoQT.NET.Tests;

public class GuideTests
{
    [Fact]
    public async Task The_guide_has_every_setting_with_its_default()
    {
        string[] guide = await File.ReadAllLinesAsync(Path.Combine(AppContext.BaseDirectory, "guide.md"), TestContext.Current.CancellationToken);

        Assert.All(new object[] { new MoqtOptions(), new PublishedTrack(new(["a"], "b")) }, settings => Assert.All(
            settings.GetType().GetProperties().Where(property => property.CanWrite),
            property => AssertListed(guide, property.Name, property.GetValue(settings))));

        Assert.All(
            typeof(MoqtMemory).GetProperties(BindingFlags.Public | BindingFlags.Static).Where(property => property.CanWrite),
            property => AssertListed(guide, property.Name, property.GetValue(null)));
    }

    private static void AssertListed(string[] guide, string name, object? value) => Assert.EndsWith(
        $" | {Describe(value)} |", Assert.Single(guide, line => line.StartsWith($"| `{name}` | ", StringComparison.Ordinal)));

    private static string Describe(object? value) => value switch
    {
        null => "not set",
        true => "yes",
        false => "no",
        TimeSpan { TotalMinutes: 1 } => "1 minute",
        TimeSpan { TotalSeconds: 1 } => "1 second",
        TimeSpan time => $"{time.TotalSeconds} seconds",
        int size when size >= 1 << 20 && size % (1 << 20) == 0 => $"{size >> 20} MiB",
        int size when size >= 1 << 10 && size % (1 << 10) == 0 => $"{size >> 10} KiB",
        int or byte => $"{value}",
        Enum => $"`{value}`",
        IReadOnlyList<MoqtDraft> drafts => drafts.Count == 1
            ? $"{drafts[0].Number}"
            : $"{string.Join(", ", drafts.Take(drafts.Count - 1).Select(draft => draft.Number))} and {drafts[^1].Number}",
        _ => throw new NotSupportedException($"{value} has no words here."),
    };
}
