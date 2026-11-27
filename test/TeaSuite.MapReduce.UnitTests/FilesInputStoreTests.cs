using System.Text;

namespace TeaSuite.MapReduce;

public sealed class FilesInputStoreTests
{
    [Fact]
    public async Task OpenReadAsync_OpensFilesInGivenOrder()
    {
        string directory = CreateTempDirectory();
        try
        {
            FileInfo first = new(Path.Combine(directory, "first.txt"));
            FileInfo second = new(Path.Combine(directory, "second.txt"));
            await File.WriteAllTextAsync(
                first.FullName,
                "first",
                TestContext.Current.CancellationToken);
            await File.WriteAllTextAsync(
                second.FullName,
                "second",
                TestContext.Current.CancellationToken);
            FilesInputStore store = new([second, first]);
            List<string> contents = [];

            await foreach (Stream stream in store.OpenReadAsync(
                TestContext.Current.CancellationToken))
            {
                await using (stream.ConfigureAwait(false))
                using (StreamReader reader = new(
                           stream,
                           Encoding.UTF8,
                           detectEncodingFromByteOrderMarks: true,
                           bufferSize: 1024,
                           leaveOpen: true))
                {
                    contents.Add(await reader.ReadToEndAsync(
                        TestContext.Current.CancellationToken));
                }
            }

            Assert.Equal(["second", "first"], contents);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public async Task OpenReadAsync_ThrowsWhenCanceledBeforeOpeningNextFile()
    {
        FilesInputStore store = new([new FileInfo("not-opened.txt")]);
        using CancellationTokenSource cancellation = new();
        cancellation.Cancel();

        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
        {
            await foreach (Stream stream in store.OpenReadAsync(cancellation.Token))
            {
                await stream.DisposeAsync();
            }
        });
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
