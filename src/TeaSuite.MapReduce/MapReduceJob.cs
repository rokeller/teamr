namespace TeaSuite.MapReduce;

/// <summary>
/// Defines the record formatters, transformations, and output settings for a
/// MapReduce run.
/// </summary>
/// <typeparam name="TInput">
/// The type of records read from the input store.
/// </typeparam>
/// <typeparam name="TKey">
/// The key type used to group mapped values; keys cannot be null.
/// </typeparam>
/// <typeparam name="TValue">
/// The type of values emitted by the map function.
/// </typeparam>
/// <typeparam name="TOutput">
/// The type of values emitted by the reduce function.
/// </typeparam>
public sealed class MapReduceJob<TInput, TKey, TValue, TOutput>
    where TKey : notnull
{
    /// <summary>
    /// Gets or initializes the formatter used to read input records.
    /// </summary>
    public required IRecordFormatter<TInput> InputFormatter { get; init; }

    /// <summary>
    /// Gets or initializes the formatter used to write reduced records.
    /// </summary>
    public required IRecordFormatter<MapOutput<TKey, TOutput>> OutputFormatter { get; init; }

    /// <summary>
    /// Gets or initializes the function that maps each input record to key/value
    /// pairs.
    /// </summary>
    public required Func<TInput, IEnumerable<MapOutput<TKey, TValue>>> Map { get; init; }

    /// <summary>
    /// Gets or initializes the function that reduces a key and its mapped values
    /// to output pairs.
    /// </summary>
    public required Func<TKey, IReadOnlyList<TValue>, IEnumerable<MapOutput<TKey, TOutput>>> Reduce { get; init; }

    /// <summary>
    /// Gets or initializes the identifier shared by all output streams opened
    /// for this run.
    /// </summary>
    public required string SegmentId { get; init; }

    /// <summary>
    /// Gets or initializes the number of output partitions.
    /// </summary>
    /// <remarks>
    /// The value must be greater than zero.
    /// </remarks>
    public int PartitionCount { get; init; } = 1;

    /// <summary>
    /// Gets or initializes the hash function used to assign reduced output keys
    /// to partitions.
    /// </summary>
    /// <remarks>
    /// When output partition assignments must match across processes, provide a
    /// stable function. If not specified, the key equality comparer's hash
    /// function is used.
    /// </remarks>
    public Func<TKey, int>? Partitioner { get; init; }

    /// <summary>
    /// Gets or initializes the comparer used to group mapped keys and, by
    /// default, hash output keys.
    /// </summary>
    public IEqualityComparer<TKey>? KeyEqualityComparer { get; init; }

    /// <summary>
    /// Gets or initializes the comparer used to order grouped keys before
    /// reducing them.
    /// </summary>
    public IComparer<TKey>? KeyOrderComparer { get; init; }

    /// <summary>
    /// Gets or initializes the maximum number of mapped records to buffer
    /// before writing a sorted shuffle run.
    /// </summary>
    /// <remarks>
    /// Set this together with <see cref="ShuffleStore"/> and
    /// <see cref="ShuffleFormatter"/> to enable spilling. This limits buffered
    /// record count, not the byte size of records or a single reduce group.
    /// </remarks>
    public int? MaxInMemoryMapOutputs { get; init; }

    /// <summary>
    /// Gets or initializes the storage used for spilled shuffle runs.
    /// </summary>
    public IShuffleStore? ShuffleStore { get; init; }

    /// <summary>
    /// Gets or initializes the formatter used to serialize mapped records in
    /// spilled shuffle runs.
    /// </summary>
    public IRecordFormatter<MapOutput<TKey, TValue>>? ShuffleFormatter { get; init; }

    /// <summary>
    /// Gets or initializes the maximum number of shuffle runs opened together
    /// during merging.
    /// </summary>
    /// <remarks>
    /// When omitted, at most 32 runs are opened at once. Values must be at least
    /// two so multi-pass compaction can make progress.
    /// </remarks>
    public int MaxOpenShuffleRuns { get; init; } = 32;
}
