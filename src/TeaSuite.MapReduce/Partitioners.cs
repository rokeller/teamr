namespace TeaSuite.MapReduce;

/// <summary>
/// Provides stable partition hash functions.
/// </summary>
public static class Partitioners
{
    /// <summary>
    /// Computes a deterministic hash for a string key.
    /// </summary>
    /// <param name="key">
    /// The string to hash.
    /// </param>
    /// <returns>
    /// A hash value suitable for partition selection.
    /// </returns>
    /// <remarks>
    /// Unlike <see cref="String.GetHashCode()"/>, this result is stable across
    /// processes, making it suitable when partition assignments must be
    /// consistent.
    /// </remarks>
    public static int String(string key) => StringPartitioner.Default.Partition(key);

    /// <summary>
    /// Computes a deterministic polynomial hash over the characters of a string.
    /// </summary>
    /// <param name="seed">
    /// The initial hash value.
    /// </param>
    /// <param name="multiplier">
    /// The multiplier applied for each character.
    /// </param>
    public readonly struct StringPartitioner(int seed, int multiplier)
    {
        internal static StringPartitioner Default = new(17, 31);

        internal int Partition(string key)
            => key.Aggregate(seed, AggregateChars);

        // Overflow is intentional: the hash is calculated modulo 2^32.
        private int AggregateChars(int hash, char ch)
            => unchecked(hash * multiplier + ch);
    }
}
