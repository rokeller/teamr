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
    /// <param name="inputStore">
    /// The source of input streams. Streams returned by it are disposed by this
    /// method.
    /// </param>
    /// <param name="outputStore">
    /// The destination for partition and segment streams. Returned streams are
    /// disposed by this method.
    /// </param>
    /// <param name="job">
    /// The formatters, transformations, and output settings for this run.
    /// </param>
    /// <param name="cancellationToken">
    /// A token used to cancel processing and I/O.
    /// </param>
    /// <returns>
    /// A task representing the complete MapReduce run.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// A required store or the job definition is null.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// The job's segment identifier is null, empty, or whitespace.
    /// </exception>
    /// <exception cref="ArgumentNullException">
    /// A required formatter or transformation in <paramref name="job"/> is null.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The job's partition count is not positive.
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
        IOutputStore outputStore,
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        CancellationToken cancellationToken = default)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(inputStore);
        ArgumentNullException.ThrowIfNull(outputStore);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(job.InputFormatter);
        ArgumentNullException.ThrowIfNull(job.OutputFormatter);
        ArgumentNullException.ThrowIfNull(job.Map);
        ArgumentNullException.ThrowIfNull(job.Reduce);
        ArgumentException.ThrowIfNullOrWhiteSpace(job.SegmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(job.PartitionCount);
        cancellationToken.ThrowIfCancellationRequested();

        Dictionary<TKey, List<TValue>> groups = new(
            job.KeyEqualityComparer ?? EqualityComparer<TKey>.Default);

        // Read every input stream, map its records, and retain values grouped
        // by key for reduction.
        await foreach (Stream source in inputStore.OpenReadAsync(cancellationToken)
                           .WithCancellation(cancellationToken)
                           .ConfigureAwait(false))
        {
            await using (source.ConfigureAwait(false))
            {
                await foreach (TInput input in job.InputFormatter.ReadAsync(source, cancellationToken)
                                   .WithCancellation(cancellationToken)
                                   .ConfigureAwait(false))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    foreach (MapOutput<TKey, TValue> item in job.Map(input))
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
        sortedKeys.Sort(job.KeyOrderComparer ?? Comparer<TKey>.Default);

        Stream[] outputStreams = new Stream[job.PartitionCount];
        try
        {
            // Open all partitions up front so store failures occur before any
            // reduce output is written.
            for (int partition = 0; partition < job.PartitionCount; partition++)
            {
                string partitionId = $"part-{partition.ToString("D5", CultureInfo.InvariantCulture)}";
                outputStreams[partition] = await outputStore
                    .OpenWriteAsync(partitionId, job.SegmentId, cancellationToken)
                    .ConfigureAwait(false);
            }

            // Partition using each emitted output key, which may differ from
            // the input group key.
            foreach (TKey key in sortedKeys)
            {
                cancellationToken.ThrowIfCancellationRequested();
                foreach (MapOutput<TKey, TOutput> item in job.Reduce(key, groups[key]))
                {
                    int hash = job.Partitioner?.Invoke(item.Key)
                               ?? (job.KeyEqualityComparer ?? EqualityComparer<TKey>.Default)
                                   .GetHashCode(item.Key);
                    int partition = (int)((uint)hash % (uint)job.PartitionCount);
                    await job.OutputFormatter.WriteAsync(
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
