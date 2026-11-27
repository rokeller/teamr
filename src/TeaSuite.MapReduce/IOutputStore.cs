namespace TeaSuite.MapReduce;

/// <summary>
/// Creates writable streams for output partitions and segments.
/// </summary>
public interface IOutputStore
{
    /// <summary>
    /// Opens a writable stream for the specified partition and segment.
    /// </summary>
    /// <param name="partitionId">
    /// The identifier of the output partition.
    /// </param>
    /// <param name="segmentId">
    /// The identifier of the run's output segment.
    /// </param>
    /// <param name="cancellationToken">
    /// A token used to cancel opening the stream.
    /// </param>
    /// <returns>
    /// A writable stream. The caller takes ownership of the stream.
    /// </returns>
    ValueTask<Stream> OpenWriteAsync(
        string partitionId,
        string segmentId,
        CancellationToken cancellationToken = default);
}
