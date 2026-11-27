using System.Globalization;

namespace TeaSuite.MapReduce;

/// <summary>
/// Executes an in-process map, group, reduce, and partition-write workflow.
/// </summary>
/// <remarks>
/// All mapped values are held in memory until mapping completes. This runner
/// does not spill intermediate data to disk or distribute work across processes.
/// </remarks>
public static class MapReduceRunner
{
    /// <summary>
    /// Runs a MapReduce job over the input streams and writes reduced records
    /// to output partitions.
    /// </summary>
    /// <typeparam name="TInput">The type of records read from the input store.</typeparam>
    /// <typeparam name="TKey">The key type used to group mapped values; keys cannot be null.</typeparam>
    /// <typeparam name="TValue">The type of values emitted by the map function.</typeparam>
    /// <typeparam name="TOutput">The type of values emitted by the reduce function.</typeparam>
    /// <param name="inputStore">
    /// The source of input streams. Streams returned by it are disposed by this
    /// method.
    /// </param>
    /// <param name="inputFormatter">
    /// The formatter used to read input records.</param>
    /// <param name="outputStore">
    /// The destination for partition and segment streams. Returned streams are
    /// disposed by this method.
    /// </param>
    /// <param name="outputFormatter">
    /// The formatter used to write reduced records.
    /// </param>
    /// <param name="map">
    /// Maps each input record to zero or more key/value pairs.
    /// </param>
    /// <param name="reduce">
    /// Reduces the values associated with a key to zero or more output key/value
    /// pairs.
    /// </param>
    /// <param name="segmentId">
    /// The identifier shared by all output streams opened for this run.
    /// </param>
    /// <param name="partitionCount">
    /// The number of output partitions; must be greater than zero.
    /// </param>
    /// <param name="partitioner">
    /// An optional hash function used to assign reduced output keys to
    /// partitions. Provide a stable implementation when partition assignments
    /// must match across processes.
    /// </param>
    /// <param name="keyEqualityComparer">
    /// The comparer used to group mapped keys and, by default, hash reduced
    /// output keys.
    /// </param>
    /// <param name="keyOrderComparer">
    /// The comparer used to order grouped keys before reducing them.
    /// </param>
    /// <param name="cancellationToken">
    /// A token used to cancel processing and I/O.
    /// </param>
    /// <returns>
    /// A task representing the complete MapReduce run.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// A required store, formatter, map function, or reduce function is null.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="segmentId"/> is null, empty, or whitespace.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="partitionCount"/> is not positive.
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// The operation is canceled.
    /// </exception>
    /// <remarks>
    /// Grouped values are held in memory. Output streams are opened before
    /// reduction, and every stream successfully opened by this method is
    /// disposed even if processing fails.
    /// </remarks>
    public static async Task RunAsync<TInput, TKey, TValue, TOutput>(
        IInputStore inputStore,
        IRecordFormatter<TInput> inputFormatter,
        IOutputStore outputStore,
        IRecordFormatter<MapOutput<TKey, TOutput>> outputFormatter,
        Func<TInput, IEnumerable<MapOutput<TKey, TValue>>> map,
        Func<TKey, IReadOnlyList<TValue>, IEnumerable<MapOutput<TKey, TOutput>>> reduce,
        string segmentId,
        int partitionCount = 1,
        Func<TKey, int>? partitioner = null,
        IEqualityComparer<TKey>? keyEqualityComparer = null,
        IComparer<TKey>? keyOrderComparer = null,
        CancellationToken cancellationToken = default)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(inputStore);
        ArgumentNullException.ThrowIfNull(inputFormatter);
        ArgumentNullException.ThrowIfNull(outputStore);
        ArgumentNullException.ThrowIfNull(outputFormatter);
        ArgumentNullException.ThrowIfNull(map);
        ArgumentNullException.ThrowIfNull(reduce);
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partitionCount);
        cancellationToken.ThrowIfCancellationRequested();

        Dictionary<TKey, List<TValue>> groups = new(
            keyEqualityComparer ?? EqualityComparer<TKey>.Default);

        // Read every input stream, map its records, and retain values grouped
        // by key for reduction.
        await foreach (Stream source in inputStore.OpenReadAsync(cancellationToken)
                           .WithCancellation(cancellationToken)
                           .ConfigureAwait(false))
        {
            await using (source.ConfigureAwait(false))
            {
                await foreach (TInput input in inputFormatter.ReadAsync(source, cancellationToken)
                                   .WithCancellation(cancellationToken)
                                   .ConfigureAwait(false))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    foreach (MapOutput<TKey, TValue> item in map(input))
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        if (!groups.TryGetValue(item.Key, out List<TValue>? values))
                        {
                            values = [];
                            groups.Add(item.Key, values);
                        }

                        values.Add(item.Value);
                    }
                }
            }
        }

        // Reduce keys in a deterministic order, independent of input stream
        // enumeration order.
        List<TKey> sortedKeys = groups.Keys.ToList();
        sortedKeys.Sort(keyOrderComparer ?? Comparer<TKey>.Default);

        Stream[] outputStreams = new Stream[partitionCount];
        try
        {
            // Open all partitions up front so store failures occur before any
            // reduce output is written.
            for (int partition = 0; partition < partitionCount; partition++)
            {
                string partitionId = $"part-{partition.ToString("D5", CultureInfo.InvariantCulture)}";
                outputStreams[partition] = await outputStore
                    .OpenWriteAsync(partitionId, segmentId, cancellationToken)
                    .ConfigureAwait(false);
            }

            // Partition using each emitted output key, which may differ from
            // the input group key.
            foreach (TKey key in sortedKeys)
            {
                cancellationToken.ThrowIfCancellationRequested();
                foreach (MapOutput<TKey, TOutput> item in reduce(key, groups[key]))
                {
                    int hash = partitioner?.Invoke(item.Key)
                               ?? (keyEqualityComparer ?? EqualityComparer<TKey>.Default)
                                   .GetHashCode(item.Key);
                    int partition = (int)((uint)hash % (uint)partitionCount);
                    await outputFormatter.WriteAsync(
                            outputStreams[partition],
                            item,
                            cancellationToken)
                        .ConfigureAwait(false);
                }
            }
        }
        finally
        {
            foreach (Stream? stream in outputStreams)
            {
                if (stream is not null)
                {
                    await stream.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }
}
