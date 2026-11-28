using System.Runtime.CompilerServices;
using System.Text;

namespace TeaSuite.MapReduce;

public sealed class MapReduceRunnerTests
{
    [Fact]
    public async Task RunAsync_MapsGroupsAndReducesRecordsAcrossInputStreams()
    {
        MemoryInputStore inputStore = new("pear apple pear", "apple plum");
        MemoryOutputStore outputStore = new();
        JsonLinesFormatter<MapOutput<string, int>> outputFormatter = new();

        await MapReduceRunner.RunAsync(
            inputStore,
            outputStore,
            new MapReduceJob<string, string, int, int>
            {
                InputFormatter = new JsonLinesFormatter<string>(),
                OutputFormatter = outputFormatter,
                Map = text => text.Split(' ', StringSplitOptions.RemoveEmptyEntries)
                    .Select(word => new MapOutput<string, int>(word, 1)),
                Reduce = (word, counts) => [new MapOutput<string, int>(word, counts.Sum())],
                SegmentId = "worker-1"
            },
            TestContext.Current.CancellationToken);

        List<MapOutput<string, int>> results = await outputStore.ReadAllAsync(outputFormatter);
        Assert.Equal(
            [
                new MapOutput<string, int>("apple", 2),
                new MapOutput<string, int>("pear", 2),
                new MapOutput<string, int>("plum", 1)
            ],
            results);
    }

    [Fact]
    public async Task RunAsync_SpillsAndMergesRunsAndDeletesTemporaryFiles()
    {
        string shuffleDirectory = Path.Combine(
            Path.GetTempPath(),
            $"TeaSuite.MapReduce.Tests-{Guid.NewGuid():N}");
        MemoryOutputStore outputStore = new();
        JsonLinesFormatter<MapOutput<string, int>> outputFormatter = new();

        try
        {
            await MapReduceRunner.RunAsync(
                new MemoryInputStore("pear apple pear", "apple plum"),
                outputStore,
                new MapReduceJob<string, string, int, int>
                {
                    InputFormatter = new JsonLinesFormatter<string>(),
                    OutputFormatter = outputFormatter,
                    Map = text => text.Split(' ', StringSplitOptions.RemoveEmptyEntries)
                        .Select(word => new MapOutput<string, int>(word, 1)),
                    Reduce = (word, counts) => [new MapOutput<string, int>(word, counts.Sum())],
                    SegmentId = "spill-worker",
                    MaxInMemoryMapOutputs = 2,
                    MaxOpenShuffleRuns = 2,
                    ShuffleStore = new FileShuffleStore(new DirectoryInfo(shuffleDirectory)),
                    ShuffleFormatter = new JsonLinesFormatter<MapOutput<string, int>>()
                },
                TestContext.Current.CancellationToken);

            List<MapOutput<string, int>> results = await outputStore.ReadAllAsync(outputFormatter);
            Assert.Equal(
                [
                    new MapOutput<string, int>("apple", 2),
                    new MapOutput<string, int>("pear", 2),
                    new MapOutput<string, int>("plum", 1)
                ],
                results);
            Assert.Empty(Directory.GetFiles(shuffleDirectory));
        }
        finally
        {
            if (Directory.Exists(shuffleDirectory))
            {
                Directory.Delete(shuffleDirectory, recursive: true);
            }
        }
    }

    [Fact]
    public async Task RunAsync_RejectsIncompleteSpillConfiguration()
    {
        await Assert.ThrowsAsync<ArgumentException>(() =>
            MapReduceRunner.RunAsync(
                new MemoryInputStore("unused"),
                new MemoryOutputStore(),
                new MapReduceJob<string, string, int, int>
                {
                    InputFormatter = new JsonLinesFormatter<string>(),
                    OutputFormatter = new JsonLinesFormatter<MapOutput<string, int>>(),
                    Map = value => [new MapOutput<string, int>(value, 1)],
                    Reduce = (key, values) => [new MapOutput<string, int>(key, values.Sum())],
                    SegmentId = "worker",
                    MaxInMemoryMapOutputs = 2
                },
                TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task RunAsync_DeletesSpillFilesWhenMappingFails()
    {
        string shuffleDirectory = Path.Combine(
            Path.GetTempPath(),
            $"TeaSuite.MapReduce.Tests-{Guid.NewGuid():N}");

        try
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                MapReduceRunner.RunAsync(
                    new MemoryInputStore("first", "second", "failure"),
                    new MemoryOutputStore(),
                    new MapReduceJob<string, string, int, int>
                    {
                        InputFormatter = new JsonLinesFormatter<string>(),
                        OutputFormatter = new JsonLinesFormatter<MapOutput<string, int>>(),
                        Map = value =>
                        {
                            if (value == "failure")
                            {
                                throw new InvalidOperationException("Map failed.");
                            }

                            return [new MapOutput<string, int>(value, 1)];
                        },
                        Reduce = (key, values) => [new MapOutput<string, int>(key, values.Sum())],
                        SegmentId = "failed-worker",
                        MaxInMemoryMapOutputs = 1,
                        ShuffleStore = new FileShuffleStore(new DirectoryInfo(shuffleDirectory)),
                        ShuffleFormatter = new JsonLinesFormatter<MapOutput<string, int>>()
                    },
                    TestContext.Current.CancellationToken));

            Assert.Empty(Directory.GetFiles(shuffleDirectory));
        }
        finally
        {
            if (Directory.Exists(shuffleDirectory))
            {
                Directory.Delete(shuffleDirectory, recursive: true);
            }
        }
    }

    [Fact]
    public async Task RunAsync_WritesIndependentSegmentsForSeparateWorkers()
    {
        MemoryOutputStore outputStore = new();
        JsonLinesFormatter<MapOutput<string, int>> formatter = new();

        foreach ((string worker, string item) in new[] {
            ("worker-a", "one"),
            ("worker-b", "two"),
            })
        {
            await MapReduceRunner.RunAsync(
                new MemoryInputStore(item),
                outputStore,
                new MapReduceJob<string, string, int, int>
                {
                    InputFormatter = new JsonLinesFormatter<string>(),
                    OutputFormatter = formatter,
                    Map = value => [new MapOutput<string, int>(value, 1)],
                    Reduce = (key, values) => [new MapOutput<string, int>(key, values.Sum())],
                    SegmentId = worker
                },
                TestContext.Current.CancellationToken);
        }

        Assert.Equal(2, outputStore.SegmentCount);
    }

    [Fact]
    public async Task RunAsync_RejectsZeroOutputPartitions()
    {
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            MapReduceRunner.RunAsync(
                new MemoryInputStore("unused"),
                new MemoryOutputStore(),
                new MapReduceJob<string, string, int, int>
                {
                    InputFormatter = new JsonLinesFormatter<string>(),
                    OutputFormatter = new JsonLinesFormatter<MapOutput<string, int>>(),
                    Map = value => [new MapOutput<string, int>(value, 1)],
                    Reduce = (key, values) => [new MapOutput<string, int>(key, values.Sum())],
                    SegmentId = "worker",
                    PartitionCount = 0
                },
                TestContext.Current.CancellationToken));
    }

    private sealed class MemoryInputStore(params string[] records) : IInputStore
    {
        public async IAsyncEnumerable<Stream> OpenReadAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            foreach (string record in records)
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return new MemoryStream(Encoding.UTF8.GetBytes($"\"{record}\"\n"));
            }
        }
    }

    private sealed class MemoryOutputStore : IOutputStore
    {
        private readonly Dictionary<(string Partition, string Segment), MemoryStream> _streams = [];

        public int SegmentCount => _streams.Count;

        public ValueTask<Stream> OpenWriteAsync(
            string partitionId,
            string segmentId,
            CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            MemoryStream stream = new();
            _streams.Add((partitionId, segmentId), stream);
            return ValueTask.FromResult<Stream>(stream);
        }

        public async Task<List<MapOutput<string, int>>> ReadAllAsync(
            IRecordFormatter<MapOutput<string, int>> formatter)
        {
            List<MapOutput<string, int>> records = new();
            foreach (MemoryStream stream in _streams.Values)
            {
                await using MemoryStream readStream = new(stream.ToArray());
                await foreach (MapOutput<string, int> record in formatter.ReadAsync(readStream))
                {
                    records.Add(record);
                }
            }

            return records;
        }
    }
}
