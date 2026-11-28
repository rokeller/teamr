namespace TeaSuite.MapReduce;

/// <summary>
/// Reads and writes records in a chosen serialization and framing format.
/// </summary>
/// <typeparam name="T">
/// The record type handled by the formatter.
/// </typeparam>
public interface IRecordFormatter<T>
{
    /// <summary>
    /// Reads records from a stream asynchronously.
    /// </summary>
    /// <param name="source">
    /// The readable stream containing records.
    /// </param>
    /// <param name="cancellationToken">
    /// A token used to cancel reading.
    /// </param>
    /// <returns>
    /// An asynchronous sequence of deserialized records.
    /// </returns>
    /// <remarks>
    /// The formatter must not dispose <paramref name="source"/>.
    /// </remarks>
    IAsyncEnumerable<T> ReadAsync(Stream source, CancellationToken cancellationToken = default);

    /// <summary>
    /// Writes a record to a stream asynchronously.
    /// </summary>
    /// <param name="destination">
    /// The writable stream to receive the record.
    /// </param>
    /// <param name="record">
    /// The record to serialize.
    /// </param>
    /// <param name="cancellationToken">
    /// A token used to cancel writing.
    /// </param>
    /// <returns>
    /// A task representing the asynchronous write operation.
    /// </returns>
    /// <remarks>
    /// The formatter must not dispose <paramref name="destination"/>.
    /// </remarks>
    ValueTask WriteAsync(Stream destination, T record, CancellationToken cancellationToken = default);
}
