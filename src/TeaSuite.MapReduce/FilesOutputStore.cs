namespace TeaSuite.MapReduce;

/// <summary>
/// Writes output partitions to files in a directory.
/// </summary>
/// <param name="dir">
/// The existing directory in which output files are created.
/// </param>
/// <param name="fileExtension">
/// The suffix appended to each output file name, such as <c>.csv</c>.
/// </param>
/// <remarks>
/// Files are named <c>{partitionId}_{segmentId}{fileExtension}</c>. Opening an
/// existing file truncates it. The store also disposes any streams that remain
/// open when the store itself is disposed.
/// </remarks>
public class FilesOutputStore(DirectoryInfo dir, string fileExtension = "") : IOutputStore, IDisposable
{
    private readonly Dictionary<(string Partition, string Segment), Stream> _streams = [];
    private bool disposedValue;

    /// <inheritdoc/>
    /// <remarks>
    /// The output directory must already exist. The returned stream is tracked
    /// and will be disposed when this store is disposed.
    /// </remarks>
    public ValueTask<Stream> OpenWriteAsync(
        string partitionId,
        string segmentId,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        FileInfo file = new(Path.Combine(dir.FullName,
            $"{partitionId}_{segmentId}{fileExtension}"));
        Stream stream = file.Open(FileMode.Create, FileAccess.Write, FileShare.None);
        _streams.Add((partitionId, segmentId), stream);
        return ValueTask.FromResult<Stream>(stream);
    }

    /// <summary>
    /// Releases the streams owned by this store.
    /// </summary>
    /// <param name="disposing">
    /// <see langword="true"/> when called from <see cref="Dispose()"/>.
    /// </param>
    protected virtual void Dispose(bool disposing)
    {
        if (!disposedValue)
        {
            if (disposing)
            {
                foreach (Stream stream in _streams.Values)
                {
                    // Gracefully dispose of the stream.
                    using (stream) { }
                }
            }

            _streams.Clear();
            disposedValue = true;
        }
    }

    /// <summary>
    /// Disposes all streams opened by this store.
    /// </summary>
    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }
}
