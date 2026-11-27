using System.Globalization;

namespace TeaSuite.MapReduce;

public static class MapReduceRunner
{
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

        List<TKey> sortedKeys = groups.Keys.ToList();
        sortedKeys.Sort(keyOrderComparer ?? Comparer<TKey>.Default);

        Stream[] outputStreams = new Stream[partitionCount];
        try
        {
            for (int partition = 0; partition < partitionCount; partition++)
            {
                string partitionId = $"part-{partition.ToString("D5", CultureInfo.InvariantCulture)}";
                outputStreams[partition] = await outputStore
                    .OpenWriteAsync(partitionId, segmentId, cancellationToken)
                    .ConfigureAwait(false);
            }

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
