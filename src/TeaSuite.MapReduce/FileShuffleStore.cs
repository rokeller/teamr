namespace TeaSuite.MapReduce;

/// <summary>
/// Stores shuffle runs as temporary files in a directory.
/// </summary>
/// <param name="directory">
/// The directory in which shuffle files are stored.
/// </param>
/// <remarks>
/// The directory is created when needed. Files are named with a job GUID and
/// run number and are deleted by the runner when the job finishes. This stores
/// intermediate data on disk but does not provide job recovery after a process
/// crash.
/// </remarks>
public sealed class FileShuffleStore(DirectoryInfo directory) : IShuffleStore
{
    /// <inheritdoc />
    public ValueTask<Stream> OpenWriteAsync(
        Guid jobId,
        int runNumber,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Directory.CreateDirectory(directory.FullName);
        FileStream stream = new(
            GetPath(jobId, runNumber),
            FileMode.CreateNew,
            FileAccess.Write,
            FileShare.None,
            bufferSize: 64 * 1024,
            options: FileOptions.Asynchronous | FileOptions.SequentialScan);
        return ValueTask.FromResult<Stream>(stream);
    }

    /// <inheritdoc />
    public ValueTask<Stream> OpenReadAsync(
        Guid jobId,
        int runNumber,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Stream stream = new FileStream(
            GetPath(jobId, runNumber),
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            bufferSize: 64 * 1024,
            options: FileOptions.Asynchronous | FileOptions.SequentialScan);
        return ValueTask.FromResult(stream);
    }

    /// <inheritdoc />
    public ValueTask DeleteAsync(
        Guid jobId,
        int runNumber,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        File.Delete(GetPath(jobId, runNumber));
        return ValueTask.CompletedTask;
    }

    private string GetPath(Guid jobId, int runNumber)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(runNumber);
        return Path.Combine(directory.FullName, $"{jobId:N}-{runNumber:D8}.shuffle");
    }
}
