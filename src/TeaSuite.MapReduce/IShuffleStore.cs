namespace TeaSuite.MapReduce;

/// <summary>
/// Stores sorted intermediate runs created while spilling a MapReduce shuffle.
/// </summary>
/// <remarks>
/// A store may use local files or another persistent medium. Runs only need to
/// remain available for the duration of a job; the runner deletes each run
/// after processing, including when processing fails. Deleting a missing run
/// must be safe, since cleanup may be retried after a partial deletion failure.
/// </remarks>
public interface IShuffleStore
{
    /// <summary>
    /// Opens a new intermediate run for writing.
    /// </summary>
    /// <param name="jobId">
    /// The unique identifier of the current job execution.
    /// </param>
    /// <param name="runNumber">
    /// The zero-based run number within the job.
    /// </param>
    /// <param name="cancellationToken">
    /// A token used to cancel the operation.
    /// </param>
    /// <returns>
    /// A writable stream owned and disposed by the caller.
    /// </returns>
    ValueTask<Stream> OpenWriteAsync(
        Guid jobId,
        int runNumber,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Opens an intermediate run for reading.
    /// </summary>
    /// <param name="jobId">
    /// The unique identifier of the current job execution.
    /// </param>
    /// <param name="runNumber">
    /// The zero-based run number within the job.
    /// </param>
    /// <param name="cancellationToken">
    /// A token used to cancel the operation.
    /// </param>
    /// <returns>
    /// A readable stream owned and disposed by the caller.
    /// </returns>
    ValueTask<Stream> OpenReadAsync(
        Guid jobId,
        int runNumber,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes an intermediate run. Deleting a run that does not exist is a no-op.
    /// </summary>
    /// <param name="jobId">
    /// The unique identifier of the current job execution.
    /// </param>
    /// <param name="runNumber">
    /// The zero-based run number within the job.
    /// </param>
    /// <param name="cancellationToken">
    /// A token used to cancel the operation.
    /// </param>
    ValueTask DeleteAsync(
        Guid jobId,
        int runNumber,
        CancellationToken cancellationToken = default);
}
