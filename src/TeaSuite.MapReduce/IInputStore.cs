namespace TeaSuite.MapReduce;

/// <summary>
/// Provides readable streams containing input data for a MapReduce run.
/// </summary>
public interface IInputStore
{
    /// <summary>
    /// Opens the streams that contain input records.
    /// </summary>
    /// <param name="cancellationToken">
    /// A token used to cancel opening or enumerating the streams.
    /// </param>
    /// <returns>
    /// An asynchronous sequence of readable streams. The caller takes ownership
    /// of each stream.
    /// </returns>
    IAsyncEnumerable<Stream> OpenReadAsync(CancellationToken cancellationToken = default);
}
