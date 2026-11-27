namespace TeaSuite.MapReduce;

/// <summary>
/// Represents a key/value pair emitted by a map or reduce function.
/// </summary>
/// <typeparam name="TKey">
/// The key used for grouping and output partitioning.
/// </typeparam>
/// <typeparam name="TValue">
/// The value associated with the key.
/// </typeparam>
/// <param name="Key">
/// The key for this output.
/// </param>
/// <param name="Value">
/// The value for this output.
/// </param>
public readonly record struct MapOutput<TKey, TValue>(TKey Key, TValue Value);
