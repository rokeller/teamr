# TeaSuite Map/Reduce

A small .NET library for running map/shuffle/reduce jobs inside an application
process. It uses asynchronous streams at the storage boundary and lets callers
choose how records are framed and serialized.

## Core flow

1. `IInputStore` provides one or more readable streams.
2. `IRecordFormatter<T>` reads records from each stream.
3. The map function emits `MapOutput<TKey, TValue>` values. The runner groups
   mapped values by key in memory, then visits keys in sorted order.
4. The reduce function emits `MapOutput<TKey, TOutput>` values. The runner
   writes them into output partitions using `IOutputStore`.

The runner owns and disposes streams returned by both stores. Each run writes a
separate `segmentId` into every partition; use a unique segment ID per
process/run so output stores do not need concurrent append support. A downstream
step can merge the segments.

The shuffle is currently memory-resident, so this first version is intended for
bounded jobs that fit in process memory. Distributed execution, retries, and
spill-to-disk are not provided.

## Example

```csharp
// Word count example
var job = new MapReduceJob<string, string, int, int>
{
    InputFormatter = new JsonLinesFormatter<string>(),
    OutputFormatter = new JsonLinesFormatter<MapOutput<string, int>>(),
    Map = line => line.Split(' ', StringSplitOptions.RemoveEmptyEntries)
        .Select(word => new MapOutput<string, int>(word, 1)),
    Reduce = (word, counts) => new[]
    {
        new MapOutput<string, int>(word, counts.Sum())
    },
    SegmentId = workerId,
    PartitionCount = 8,
    Partitioner = key => key.Aggregate(
        17,
        (hash, character) => unchecked(hash * 31 + character)),
    KeyEqualityComparer = StringComparer.Ordinal,
    KeyOrderComparer = StringComparer.Ordinal
};

await MapReduceRunner.RunAsync(inputStore, outputStore, job);
```

`JsonLinesFormatter<T>` is a simple built-in formatter. Implement
`IRecordFormatter<T>` for other formats (including formats with custom framing),
and implement the store interfaces for files, databases, object storage, or
in-memory data. If output partitions must line up across separate processes,
provide a partitioner with a stable hash; the default hash is only suitable for
partitioning within one process. Supply `keyOrderComparer` for key types that do
not implement a default ordering.

Build and run tests with:

```sh
dotnet test TeaSuite.MapReduce.slnx
```
