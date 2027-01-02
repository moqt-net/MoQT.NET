using MoQT.NET.Relay;

namespace MoQT.NET.Tests.Relay;

public class PassedObjectsTests
{
    [Theory]
    [InlineData(new ulong[] { 0, 1, 2, 0, 1, 2, 3 }, new ulong[] { 0, 1, 2, 3 })]
    [InlineData(new ulong[] { 5, 3, 4, 4, 5, 3, 6, 2 }, new ulong[] { 5, 3, 4, 6, 2 })] // The 4 closes the gap between two ranges.
    [InlineData(new ulong[] { 0, 2, 4, 1, 1, 3, 0, 2, 4 }, new ulong[] { 0, 2, 4, 1, 3 })]
    [InlineData(new ulong[] { 0, 6, 4, 3, 0 }, new ulong[] { 0, 6, 4, 3 })] // With the 3, there are still only three ranges.
    [InlineData(new ulong[] { ulong.MaxValue, 0, ulong.MaxValue, 0 }, new ulong[] { ulong.MaxValue, 0 })]
    public void Each_object_is_new_once(ulong[] ids, ulong[] expected)
    {
        var passed = new PassedObjects(maxRanges: 3);

        Assert.Equal(expected, ids.Where(id => passed.TryAdd(new(7, id))));
    }

    [Fact]
    public void Groups_can_come_in_any_order()
    {
        var passed = new PassedObjects(maxRanges: 3);

        Assert.All([new(5, 1), new(7, 0), new(5, 0), new(6, 1), new(6, 2)], (Location location) => Assert.True(passed.TryAdd(location)));
        Assert.All([new(5, 1), new(7, 0), new(5, 0), new(6, 1), new(6, 2)], (Location location) => Assert.False(passed.TryAdd(location)));
    }

    // Losing an object would be worse than passing it on twice.
    [Fact]
    public void What_hasnt_grown_for_the_longest_time_is_forgotten_first()
    {
        var passed = new PassedObjects(maxRanges: 2);
        passed.TryAdd(new(1, 0));
        passed.TryAdd(new(2, 0));
        passed.TryAdd(new(1, 1));

        passed.TryAdd(new(3, 0));

        Assert.False(passed.TryAdd(new(1, 0)));
        Assert.False(passed.TryAdd(new(3, 0)));
        Assert.True(passed.TryAdd(new(2, 0)));
    }
}
