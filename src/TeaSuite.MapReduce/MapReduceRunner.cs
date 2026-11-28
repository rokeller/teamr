using System.Globalization;

namespace TeaSuite.MapReduce;

/// <summary>
/// Executes an in-process map, group, reduce, and partition-write workflow.
/// </summary>
/// <remarks>
/// The runner groups mapped values in memory unless shuffle spilling is
/// configured on the job. Spilled data is written as sorted runs, compacted to
/// respect the open-run limit, and merged while groups are reduced.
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
    /// The non-null key type used to group mapped values.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of values emitted by the map function.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of values emitted by the reduce function.
    /// </typeparam>
    /// <param name="inputStore">
    /// The source of input streams, which are disposed by this method.
    /// </param>
    /// <param name="outputStore">
    /// The destination for output partition and segment streams.
    /// </param>
    /// <param name="job">
    /// The formatters, transformations, and output settings for this run.
    /// </param>
    /// <param name="cancellationToken">
    /// A token used to cancel processing and I/O.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// An input store, output store, or required job delegate or formatter is
    /// <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// The segment identifier is blank or shuffle settings are incomplete.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The partition count, spill threshold, or configured open-run limit is
    /// invalid.
    /// </exception>
    /// <remarks>
    /// By default, mapped records are grouped in memory. Configure all three
    /// shuffle properties on <paramref name="job"/> to spill sorted runs to a
    /// store and merge them during reduction. The spill threshold limits the
    /// number of buffered map outputs; a single key's values are still held in
    /// memory while that key is reduced. The key ordering comparer must treat
    /// keys considered equal by the key equality comparer as having the same
    /// sort position.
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

        ValidateJob(job, cancellationToken);
        bool useShuffle = HasShuffleConfiguration(job);
        IEqualityComparer<TKey> equalityComparer =
            job.KeyEqualityComparer ?? EqualityComparer<TKey>.Default;
        IComparer<TKey> orderComparer =
            job.KeyOrderComparer ?? Comparer<TKey>.Default;
        RunState<TKey, TValue> state = new(equalityComparer, useShuffle);

        try
        {
            await MapInputsAsync(inputStore, job, state, orderComparer, cancellationToken)
                .ConfigureAwait(false);
            await PrepareShuffleAsync(job, state, orderComparer, cancellationToken)
                .ConfigureAwait(false);
            await WriteOutputAsync(
                    outputStore,
                    job,
                    state,
                    orderComparer,
                    equalityComparer,
                    cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            await DeleteSpillRunsAsync(job, state).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Validates required job settings and checks that optional shuffle
    /// settings form a valid configuration.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="job">
    /// The job settings to validate.
    /// </param>
    /// <param name="cancellationToken">
    /// The token checked after basic argument validation.
    /// </param>
    private static void ValidateJob<TInput, TKey, TValue, TOutput>(
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(job.InputFormatter);
        ArgumentNullException.ThrowIfNull(job.OutputFormatter);
        ArgumentNullException.ThrowIfNull(job.Map);
        ArgumentNullException.ThrowIfNull(job.Reduce);
        ArgumentException.ThrowIfNullOrWhiteSpace(job.SegmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(job.PartitionCount);
        cancellationToken.ThrowIfCancellationRequested();

        if (HasShuffleConfiguration(job)
            && (!job.MaxInMemoryMapOutputs.HasValue
                || job.ShuffleStore is null
                || job.ShuffleFormatter is null))
        {
            throw new ArgumentException(
                "MaxInMemoryMapOutputs, ShuffleStore, and ShuffleFormatter must be configured together.",
                nameof(job));
        }

        if (job.MaxInMemoryMapOutputs is int configuredLimit)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(configuredLimit);
        }

        if (HasShuffleConfiguration(job))
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(job.MaxOpenShuffleRuns, 2);
        }
    }

    /// <summary>
    /// Determines whether any shuffle-spilling option has been supplied.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="job">The job settings to inspect.
    /// </param>
    /// <returns>
    /// <see langword="true"/> if at least one shuffle option is configured;
    /// otherwise, <see langword="false"/>.
    /// </returns>
    private static bool HasShuffleConfiguration<TInput, TKey, TValue, TOutput>(
        MapReduceJob<TInput, TKey, TValue, TOutput> job)
        where TKey : notnull =>
        job.MaxInMemoryMapOutputs.HasValue
        || job.ShuffleStore is not null
        || job.ShuffleFormatter is not null;

    /// <summary>
    /// Reads each source stream, maps its records, and routes emitted pairs to
    /// either the in-memory groups or the shuffle buffer.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="inputStore">
    /// The source streams to consume.
    /// </param>
    /// <param name="job">
    /// The formatter and map function to apply.
    /// </param>
    /// <param name="state">
    /// The mutable state accumulated for this run.
    /// </param>
    /// <param name="keyComparer">
    /// The comparer used to sort spilled runs.
    /// </param>
    /// <param name="cancellationToken">
    /// The token used to cancel reading and mapping.
    /// </param>
    private static async Task MapInputsAsync<TInput, TKey, TValue, TOutput>(
        IInputStore inputStore,
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        RunState<TKey, TValue> state,
        IComparer<TKey> keyComparer,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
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
                        await AddMapOutputAsync(job, state, item, keyComparer, cancellationToken)
                            .ConfigureAwait(false);
                    }
                }
            }
        }
    }

    /// <summary>
    /// Adds one mapped pair to its in-memory group or sor the shuffle buffer
    /// and spills the shuffle buffer when it reaches the configured record limit.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="job">
    /// The job settings, including the spill threshold.
    /// </param>
    /// <param name="state">
    /// The mutable state accumulated for this run.
    /// </param>
    /// <param name="item">
    /// The mapped key/value pair to add.
    /// </param>
    /// <param name="keyComparer">
    /// The comparer used to sort a newly spilled run.
    /// </param>
    /// <param name="cancellationToken">
    /// The token used to cancel spill I/O.
    /// </param>
    private static async Task AddMapOutputAsync<TInput, TKey, TValue, TOutput>(
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        RunState<TKey, TValue> state,
        MapOutput<TKey, TValue> item,
        IComparer<TKey> keyComparer,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
        if (state.Groups is not null)
        {
            AddToGroups(state.Groups, item);
            return;
        }

        state.ShuffleBuffer.Add(item);
        // Avoid persisting small jobs below the limit to the shuffle store.
        if (state.ShuffleBuffer.Count < job.MaxInMemoryMapOutputs!.Value)
        {
            return;
        }

        await SpillRunAsync(
                job,
                state.ShuffleJobId,
                state.SpillRuns,
                state.NextRunNumber++,
                state.ShuffleBuffer,
                keyComparer,
                cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Finalizes any buffered map outputs and reduces the number of sorted runs
    /// to the configured open-run limit.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="job">
    /// The job settings, including shuffle configuration.
    /// </param>
    /// <param name="state">
    /// The mutable state accumulated for this run.
    /// </param>
    /// <param name="keyComparer">
    /// The comparer used to sort and merge runs.
    /// </param>
    /// <param name="cancellationToken">
    /// The token used to cancel shuffle I/O.
    /// </param>
    private static async Task PrepareShuffleAsync<TInput, TKey, TValue, TOutput>(
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        RunState<TKey, TValue> state,
        IComparer<TKey> keyComparer,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
        if (state.Groups is null)
        {
            if (state.SpillRuns.Count == 0)
            {
                // If no run was spilled, group the remaining buffer in memory.
                state.Groups = new(state.KeyEqualityComparer);
                foreach (MapOutput<TKey, TValue> item in state.ShuffleBuffer)
                {
                    AddToGroups(state.Groups, item);
                }

                state.ShuffleBuffer.Clear();
            }
            else if (state.ShuffleBuffer.Count > 0)
            {
                await SpillRunAsync(
                        job,
                        state.ShuffleJobId,
                        state.SpillRuns,
                        state.NextRunNumber++,
                        state.ShuffleBuffer,
                        keyComparer,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        await CompactShuffleRunsAsync(job, state, keyComparer, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Merges batches of sorted runs until no more than the configured maximum
    /// need to be open at once.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="job">
    /// The job settings, including the open-run limit.
    /// </param>
    /// <param name="state">
    /// The mutable state containing current run identifiers.
    /// </param>
    /// <param name="keyComparer">
    /// The comparer that ordered the input runs.
    /// </param>
    /// <param name="cancellationToken">
    /// The token used to cancel merge I/O.
    /// </param>
    private static async Task CompactShuffleRunsAsync<TInput, TKey, TValue, TOutput>(
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        RunState<TKey, TValue> state,
        IComparer<TKey> keyComparer,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
        while (state.SpillRuns.Count > job.MaxOpenShuffleRuns)
        {
            List<int> compactedRuns = [];
            foreach (int[] batch in state.SpillRuns.ToArray().Chunk(job.MaxOpenShuffleRuns))
            {
                if (batch.Length == 1)
                {
                    compactedRuns.Add(batch[0]);
                    continue;
                }

                int compactedRun = state.NextRunNumber++;
                // Track the destination before writing so cleanup also covers
                // a partially written run if the merge fails.
                state.SpillRuns.Add(compactedRun);
                await MergeRunsToRunAsync(
                        job,
                        state.ShuffleJobId,
                        batch,
                        compactedRun,
                        keyComparer,
                        cancellationToken)
                    .ConfigureAwait(false);

                foreach (int runNumber in batch)
                {
                    await job.ShuffleStore!.DeleteAsync(
                            state.ShuffleJobId,
                            runNumber,
                            cancellationToken: CancellationToken.None)
                        .ConfigureAwait(false);
                    state.SpillRuns.Remove(runNumber);
                }

                compactedRuns.Add(compactedRun);
            }

            state.SpillRuns = compactedRuns;
        }
    }

    /// <summary>
    /// Opens output partitions and writes records using either the in-memory
    /// groups or the merged spilled runs.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="outputStore">
    /// The destination for partition streams.
    /// </param>
    /// <param name="job">
    /// The reduce function and output settings.
    /// </param>
    /// <param name="state">
    /// The accumulated groups or spilled-run state.
    /// </param>
    /// <param name="keyComparer">
    /// The comparer used to order groups.
    /// </param>
    /// <param name="keyEqualityComparer">
    /// The comparer used to group equivalent keys.
    /// </param>
    /// <param name="cancellationToken">
    /// The token used to cancel reduction and writing.
    /// </param>
    private static async Task WriteOutputAsync<TInput, TKey, TValue, TOutput>(
        IOutputStore outputStore,
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        RunState<TKey, TValue> state,
        IComparer<TKey> keyComparer,
        IEqualityComparer<TKey> keyEqualityComparer,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
        Stream[] outputStreams = await OpenOutputStreamsAsync(
                outputStore,
                job.PartitionCount,
                job.SegmentId,
                cancellationToken)
            .ConfigureAwait(false);
        try
        {
            if (state.SpillRuns.Count > 0)
            {
                await ReduceSpilledRunsAsync(
                        job,
                        state.ShuffleJobId,
                        state.SpillRuns,
                        outputStreams,
                        keyComparer,
                        keyEqualityComparer,
                        cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            List<TKey> sortedKeys = state.Groups!.Keys.ToList();
            sortedKeys.Sort(keyComparer);
            foreach (TKey key in sortedKeys)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await WriteReducedRecordsAsync(
                        job,
                        key,
                        state.Groups[key],
                        outputStreams,
                        keyEqualityComparer,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            await DisposeStreamsAsync(outputStreams).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Opens one output stream per configured partition.
    /// </summary>
    /// <param name="outputStore">
    /// The destination that creates output streams.
    /// </param>
    /// <param name="partitionCount">
    /// The number of partitions to open.
    /// </param>
    /// <param name="segmentId">
    /// The segment identifier shared by all streams.
    /// </param>
    /// <param name="cancellationToken">
    /// The token used to cancel stream creation.
    /// </param>
    /// <returns>
    /// The streams indexed by their partition number.
    /// </returns>
    /// <remarks>
    /// If opening a later partition fails, streams already opened are disposed
    /// before the failure is propagated.
    /// </remarks>
    private static async Task<Stream[]> OpenOutputStreamsAsync(
        IOutputStore outputStore,
        int partitionCount,
        string segmentId,
        CancellationToken cancellationToken)
    {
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

            return outputStreams;
        }
        catch
        {
            await DisposeStreamsAsync(outputStreams).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Asynchronously disposes every non-null stream in a collection.
    /// </summary>
    /// <param name="streams">
    /// The streams to dispose.
    /// </param>
    private static async Task DisposeStreamsAsync(IEnumerable<Stream?> streams)
    {
        foreach (Stream? stream in streams)
        {
            if (stream is not null)
            {
                await stream.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Deletes all shuffle runs still owned by this invocation.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="job">
    /// The job containing the shuffle store, if configured.
    /// </param>
    /// <param name="state">
    /// The state containing the invocation's run identifiers.
    /// </param>
    /// <remarks>
    /// Cleanup deliberately does not use the caller's cancellation token, so
    /// cancellation of processing does not prevent deletion of temporary data.
    /// </remarks>
    private static async Task DeleteSpillRunsAsync<TInput, TKey, TValue, TOutput>(
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        RunState<TKey, TValue> state)
        where TKey : notnull
    {
        if (job.ShuffleStore is null)
        {
            return;
        }

        foreach (int runNumber in state.SpillRuns)
        {
            await job.ShuffleStore.DeleteAsync(
                    state.ShuffleJobId,
                    runNumber,
                    cancellationToken: CancellationToken.None)
                .ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Adds a mapped value to the list associated with its key, creating the
    /// list on first occurrence.
    /// </summary>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <param name="groups">
    /// The in-memory map from keys to accumulated values.
    /// </param>
    /// <param name="item">
    /// The mapped pair to add.
    /// </param>
    private static void AddToGroups<TKey, TValue>(
        Dictionary<TKey, List<TValue>> groups,
        MapOutput<TKey, TValue> item)
        where TKey : notnull
    {
        if (!groups.TryGetValue(item.Key, out List<TValue>? values))
        {
            values = [];
            groups.Add(item.Key, values);
        }

        values.Add(item.Value);
    }

    /// <summary>
    /// Sorts and serializes the current shuffle buffer as one temporary run.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="job">
    /// The job providing the shuffle store and formatter.
    /// </param>
    /// <param name="shuffleJobId">
    /// The identifier isolating this invocation's runs.
    /// </param>
    /// <param name="spillRuns">
    /// The list tracking runs that cleanup must delete.
    /// </param>
    /// <param name="runNumber">
    /// The unique number assigned to this run.
    /// </param>
    /// <param name="shuffleBuffer">
    /// The mapped records to sort and write.
    /// </param>
    /// <param name="keyComparer">
    /// The comparer used to order records by key.
    /// </param>
    /// <param name="cancellationToken">
    /// The token used to cancel writing.
    /// </param>
    /// <remarks>
    /// The buffer is cleared only after all records have been written.
    /// </remarks>
    private static async Task SpillRunAsync<TInput, TKey, TValue, TOutput>(
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        Guid shuffleJobId,
        List<int> spillRuns,
        int runNumber,
        List<MapOutput<TKey, TValue>> shuffleBuffer,
        IComparer<TKey> keyComparer,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
        shuffleBuffer.Sort((left, right) => keyComparer.Compare(left.Key, right.Key));
        spillRuns.Add(runNumber);

        await using Stream destination = await job.ShuffleStore!
            .OpenWriteAsync(shuffleJobId, runNumber, cancellationToken)
            .ConfigureAwait(false);
        foreach (MapOutput<TKey, TValue> item in shuffleBuffer)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await job.ShuffleFormatter!
                .WriteAsync(destination, item, cancellationToken)
                .ConfigureAwait(false);
        }

        shuffleBuffer.Clear();
    }

    /// <summary>
    /// Merges sorted input runs into one sorted output run using a priority
    /// queue to select the next record.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="job">
    /// The job providing the shuffle store and formatter.
    /// </param>
    /// <param name="shuffleJobId">
    /// The identifier shared by this invocation's runs.
    /// </param>
    /// <param name="inputRuns">
    /// The sorted runs to merge.
    /// </param>
    /// <param name="outputRun">
    /// The run number to write.
    /// </param>
    /// <param name="keyComparer">
    /// The comparer used to order records.
    /// </param>
    /// <param name="cancellationToken">
    /// The token used to cancel reading and writing.
    /// </param>
    /// <remarks>
    /// All opened readers and streams are disposed, including on failure.
    /// </remarks>
    private static async Task MergeRunsToRunAsync<TInput, TKey, TValue, TOutput>(
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        Guid shuffleJobId,
        IReadOnlyList<int> inputRuns,
        int outputRun,
        IComparer<TKey> keyComparer,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
        List<ShuffleRunReader<TKey, TValue>> readers = [];
        PriorityQueue<int, ShufflePriority<TKey>> queue = new(
            new ShufflePriorityComparer<TKey>(keyComparer));
        try
        {
            foreach (int runNumber in inputRuns)
            {
                Stream source = await job.ShuffleStore!
                    .OpenReadAsync(shuffleJobId, runNumber, cancellationToken)
                    .ConfigureAwait(false);
                IAsyncEnumerator<MapOutput<TKey, TValue>> records = job.ShuffleFormatter!
                    .ReadAsync(source, cancellationToken)
                    .GetAsyncEnumerator(cancellationToken);
                int readerIndex = readers.Count;
                readers.Add(new ShuffleRunReader<TKey, TValue>(runNumber, source, records));
                if (await records.MoveNextAsync().ConfigureAwait(false))
                {
                    // The run number deterministically breaks equal-key ties
                    // between different runs.
                    queue.Enqueue(
                        readerIndex,
                        new ShufflePriority<TKey>(records.Current.Key, runNumber));
                }
            }

            await using Stream destination = await job.ShuffleStore!
                .OpenWriteAsync(shuffleJobId, outputRun, cancellationToken)
                .ConfigureAwait(false);
            while (queue.TryDequeue(out int readerIndex, out _))
            {
                cancellationToken.ThrowIfCancellationRequested();
                ShuffleRunReader<TKey, TValue> reader = readers[readerIndex];
                await job.ShuffleFormatter!
                    .WriteAsync(destination, reader.Records.Current, cancellationToken)
                    .ConfigureAwait(false);
                if (await reader.Records.MoveNextAsync().ConfigureAwait(false))
                {
                    queue.Enqueue(
                        readerIndex,
                        new ShufflePriority<TKey>(reader.Records.Current.Key, reader.RunNumber));
                }
            }
        }
        finally
        {
            foreach (ShuffleRunReader<TKey, TValue> reader in readers)
            {
                try
                {
                    await reader.Records.DisposeAsync().ConfigureAwait(false);
                }
                finally
                {
                    await reader.Stream.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }

    /// <summary>
    /// Performs a k-way merge of sorted runs, collecting values for each
    /// equality-comparer group before reducing and writing it.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="job">
    /// The job providing the shuffle store, formatter, and reducer.
    /// </param>
    /// <param name="shuffleJobId">
    /// The identifier shared by this invocation's runs.
    /// </param>
    /// <param name="spillRuns">
    /// The sorted runs to merge.
    /// </param>
    /// <param name="outputStreams">
    /// The output streams indexed by partition.
    /// </param>
    /// <param name="keyComparer">
    /// The ordering comparer used by the merge queue.
    /// </param>
    /// <param name="keyEqualityComparer">
    /// The comparer defining key groups.
    /// </param>
    /// <param name="cancellationToken">
    /// The token used to cancel merging and writing.
    /// </param>
    /// <remarks>
    /// Correct grouping requires keys equal under
    /// <paramref name="keyEqualityComparer"/> to occupy the same position in
    /// the order defined by <paramref name="keyComparer"/>.
    /// </remarks>
    private static async Task ReduceSpilledRunsAsync<TInput, TKey, TValue, TOutput>(
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        Guid shuffleJobId,
        IReadOnlyList<int> spillRuns,
        Stream[] outputStreams,
        IComparer<TKey> keyComparer,
        IEqualityComparer<TKey> keyEqualityComparer,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
        List<ShuffleRunReader<TKey, TValue>> readers = [];
        PriorityQueue<int, ShufflePriority<TKey>> queue = new(
            new ShufflePriorityComparer<TKey>(keyComparer));
        try
        {
            foreach (int runNumber in spillRuns)
            {
                Stream source = await job.ShuffleStore!
                    .OpenReadAsync(shuffleJobId, runNumber, cancellationToken)
                    .ConfigureAwait(false);
                IAsyncEnumerator<MapOutput<TKey, TValue>> records = job.ShuffleFormatter!
                    .ReadAsync(source, cancellationToken)
                    .GetAsyncEnumerator(cancellationToken);
                int readerIndex = readers.Count;
                readers.Add(new ShuffleRunReader<TKey, TValue>(runNumber, source, records));
                if (await records.MoveNextAsync().ConfigureAwait(false))
                {
                    queue.Enqueue(
                        readerIndex,
                        new ShufflePriority<TKey>(records.Current.Key, runNumber));
                }
            }

            while (queue.TryDequeue(out int readerIndex, out ShufflePriority<TKey> priority))
            {
                cancellationToken.ThrowIfCancellationRequested();
                TKey key = priority.Key;
                List<TValue> values = [];
                values.Add(readers[readerIndex].Records.Current.Value);
                await AdvanceReaderAsync(readers, readerIndex, queue, cancellationToken)
                    .ConfigureAwait(false);

                // Sorted runs make equal keys adjacent in the queue. Consume
                // every matching head before invoking the reducer for this key.
                while (queue.TryPeek(out readerIndex, out ShufflePriority<TKey> nextPriority)
                       && keyEqualityComparer.Equals(key, nextPriority.Key))
                {
                    queue.Dequeue();
                    values.Add(readers[readerIndex].Records.Current.Value);
                    await AdvanceReaderAsync(readers, readerIndex, queue, cancellationToken)
                        .ConfigureAwait(false);
                }

                await WriteReducedRecordsAsync(
                        job,
                        key,
                        values,
                        outputStreams,
                        keyEqualityComparer,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            foreach (ShuffleRunReader<TKey, TValue> reader in readers)
            {
                try
                {
                    await reader.Records.DisposeAsync().ConfigureAwait(false);
                }
                finally
                {
                    await reader.Stream.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }

    /// <summary>
    /// Advances one run reader and queues its next record, if any.
    /// </summary>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <param name="readers">
    /// All readers participating in the merge.
    /// </param>
    /// <param name="readerIndex">
    /// The index of the reader to advance.
    /// </param>
    /// <param name="queue">
    /// The merge queue of current reader records.
    /// </param>
    /// <param name="cancellationToken">
    /// The token checked before advancing the reader.
    /// </param>
    private static async Task AdvanceReaderAsync<TKey, TValue>(
        IReadOnlyList<ShuffleRunReader<TKey, TValue>> readers,
        int readerIndex,
        PriorityQueue<int, ShufflePriority<TKey>> queue,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
        cancellationToken.ThrowIfCancellationRequested();
        ShuffleRunReader<TKey, TValue> reader = readers[readerIndex];
        if (await reader.Records.MoveNextAsync().ConfigureAwait(false))
        {
            // The run number deterministically breaks equal-key ties between runs.
            queue.Enqueue(
                readerIndex,
                new ShufflePriority<TKey>(reader.Records.Current.Key, reader.RunNumber));
        }
    }

    /// <summary>
    /// Reduces one key's values and writes each emitted result to its assigned
    /// output partition.
    /// </summary>
    /// <typeparam name="TInput">
    /// The type of input records.
    /// </typeparam>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <typeparam name="TOutput">
    /// The type of reduced values.
    /// </typeparam>
    /// <param name="job">
    /// The reducer, formatter, and partition settings.
    /// </param>
    /// <param name="key">
    /// The key whose accumulated values are being reduced.
    /// </param>
    /// <param name="values">
    /// The mapped values associated with <paramref name="key"/>.
    /// </param>
    /// <param name="outputStreams">
    /// The output streams indexed by partition.
    /// </param>
    /// <param name="keyEqualityComparer">
    /// The comparer used to hash output keys by default.
    /// </param>
    /// <param name="cancellationToken">
    /// The token used to cancel reducing and writing.
    /// </param>
    private static async Task WriteReducedRecordsAsync<TInput, TKey, TValue, TOutput>(
        MapReduceJob<TInput, TKey, TValue, TOutput> job,
        TKey key,
        IReadOnlyList<TValue> values,
        Stream[] outputStreams,
        IEqualityComparer<TKey> keyEqualityComparer,
        CancellationToken cancellationToken)
        where TKey : notnull
    {
        foreach (MapOutput<TKey, TOutput> item in job.Reduce(key, values))
        {
            cancellationToken.ThrowIfCancellationRequested();
            int hash = job.Partitioner?.Invoke(item.Key)
                       ?? keyEqualityComparer.GetHashCode(item.Key);
            // Map hash codes into the valid partition range.
            int partition = (int)((uint)hash % (uint)job.PartitionCount);
            await job.OutputFormatter.WriteAsync(
                    outputStreams[partition],
                    item,
                    cancellationToken)
                .ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Holds the mutable data and identifiers used during one runner invocation.
    /// </summary>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <param name="keyEqualityComparer">
    /// The comparer used to create in-memory groups.
    /// </param>
    /// <param name="useShuffle">
    /// Whether mapped records should be buffered for shuffle spilling instead
    /// of grouped immediately.
    /// </param>
    private sealed class RunState<TKey, TValue>(
        IEqualityComparer<TKey> keyEqualityComparer,
        bool useShuffle)
        where TKey : notnull
    {
        /// <summary>
        /// Gets the comparer used for in-memory grouping.
        /// </summary>
        public IEqualityComparer<TKey> KeyEqualityComparer { get; } = keyEqualityComparer;

        /// <summary>
        /// Gets or sets grouped values. A <see langword="null"/> value signals
        /// that mapped records are being buffered for shuffle spilling.
        /// </summary>
        public Dictionary<TKey, List<TValue>>? Groups { get; set; } =
            useShuffle ? null : new(keyEqualityComparer);

        /// <summary>
        /// Gets the mapped records waiting to be spilled to the shuffle store.
        /// </summary>
        public List<MapOutput<TKey, TValue>> ShuffleBuffer { get; } = [];

        /// <summary>
        /// Gets or sets the run identifiers requiring cleanup.
        /// </summary>
        public List<int> SpillRuns { get; set; } = [];

        /// <summary>
        /// Gets the identifier isolating this invocation's shuffle files.
        /// </summary>
        public Guid ShuffleJobId { get; } = Guid.NewGuid();

        /// <summary>
        /// Gets or sets the next run number to assign.
        /// </summary>
        public int NextRunNumber { get; set; }
    }

    /// <summary>
    /// Owns an opened shuffle stream and its active asynchronous record reader.
    /// </summary>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <typeparam name="TValue">
    /// The type of mapped values.
    /// </typeparam>
    /// <param name="runNumber">
    /// The run number used to order equal-key records.
    /// </param>
    /// <param name="stream">
    /// The open stream backing the reader.
    /// </param>
    /// <param name="records">
    /// The asynchronous record enumerator.
    /// </param>
    private sealed class ShuffleRunReader<TKey, TValue>(
        int runNumber,
        Stream stream,
        IAsyncEnumerator<MapOutput<TKey, TValue>> records)
        where TKey : notnull
    {
        /// <summary>
        /// Gets the run number used to break equal-key merge ties.
        /// </summary>
        public int RunNumber { get; } = runNumber;

        /// <summary>
        /// Gets the stream backing the reader.
        /// </summary>
        public Stream Stream { get; } = stream;

        /// <summary>
        /// Gets the asynchronous reader for mapped records.
        /// </summary>
        public IAsyncEnumerator<MapOutput<TKey, TValue>> Records { get; } = records;
    }

    /// <summary>
    /// Represents a merge-queue priority, ordered first by key and then by run.
    /// </summary>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <param name="Key">
    /// The key used as the primary sort value.
    /// </param>
    /// <param name="RunNumber">
    /// The tie-breaker identifying the source run.
    /// </param>
    private readonly record struct ShufflePriority<TKey>(TKey Key, int RunNumber)
        where TKey : notnull;

    /// <summary>
    /// Orders merge priorities by key, using run number as a deterministic
    /// tie-breaker.
    /// </summary>
    /// <typeparam name="TKey">
    /// The non-null grouping key type.
    /// </typeparam>
    /// <param name="keyComparer">
    /// The comparer used to order keys.
    /// </param>
    private sealed class ShufflePriorityComparer<TKey>(IComparer<TKey> keyComparer)
        : IComparer<ShufflePriority<TKey>>
        where TKey : notnull
    {
        /// <summary>
        /// Compares two priorities in merge order.
        /// </summary>
        /// <param name="left">
        /// The first priority.
        /// </param>
        /// <param name="right">
        /// The second priority.
        /// </param>
        /// <returns>
        /// A value less than, equal to, or greater than zero according to merge
        /// order.
        /// </returns>
        public int Compare(ShufflePriority<TKey> left, ShufflePriority<TKey> right)
        {
            int keyOrder = keyComparer.Compare(left.Key, right.Key);
            return keyOrder != 0 ? keyOrder : left.RunNumber.CompareTo(right.RunNumber);
        }
    }
}
