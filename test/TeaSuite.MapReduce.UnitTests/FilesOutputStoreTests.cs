using System.Text;

namespace TeaSuite.MapReduce;

public sealed class FilesOutputStoreTests
{
    [Fact]
    public async Task OpenWriteAsync_CreatesNamedFileAndReplacesExistingContent()
    {
        string directory = CreateTempDirectory();
        try
        {
            string path = Path.Combine(directory, "part-00002_worker-1.csv");
            await File.WriteAllTextAsync(
                path,
                "previous output",
                TestContext.Current.CancellationToken);

            using (FilesOutputStore store = new(new DirectoryInfo(directory), ".csv"))
            {
                Stream output = await store.OpenWriteAsync(
                    "part-00002",
                    "worker-1",
                    TestContext.Current.CancellationToken);
                await output.WriteAsync(
                    Encoding.UTF8.GetBytes("new output"),
                    TestContext.Current.CancellationToken);
            }

            Assert.Equal(
                "new output",
                await File.ReadAllTextAsync(path, TestContext.Current.CancellationToken));
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public async Task Dispose_ClosesStreamsOpenedByTheStore()
    {
        string directory = CreateTempDirectory();
        try
        {
            FilesOutputStore store = new(new DirectoryInfo(directory));
            Stream output = await store.OpenWriteAsync(
                "part-00000",
                "worker",
                TestContext.Current.CancellationToken);

            store.Dispose();

            Assert.False(output.CanWrite);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public async Task OpenWriteAsync_DoesNotCreateFileWhenCanceled()
    {
        string directory = CreateTempDirectory();
        try
        {
            using FilesOutputStore store = new(new DirectoryInfo(directory));
            using CancellationTokenSource cancellation = new();
            cancellation.Cancel();

            await Assert.ThrowsAsync<OperationCanceledException>(async () =>
                await store.OpenWriteAsync("part-00000", "worker", cancellation.Token));

            Assert.Empty(Directory.GetFiles(directory));
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static string CreateTempDirectory()
    {
        string directory = Path.Combine(
            Path.GetTempPath(),
            $"TeaSuite.MapReduce.UnitTests-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);
        return directory;
    }
}
