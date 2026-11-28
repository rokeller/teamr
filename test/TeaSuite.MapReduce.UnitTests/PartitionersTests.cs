namespace TeaSuite.MapReduce;

public sealed class PartitionersTests
{
    [Theory]
    [InlineData("", 17)]
    [InlineData("a", 624)]
    [InlineData("ab", 19442)]
    [InlineData("apple", 579724777)]
    [InlineData("The quick brown fox jumps over the lazy dog", -849355614)]
    public void String_ReturnsStableHashValues(string key, int expectedHash)
    {
        Assert.Equal(expectedHash, Partitioners.String(key));
    }
}
