namespace TeaSuite.MapReduce;

public interface IRecordFormatter<T>
{
    IAsyncEnumerable<T> ReadAsync(Stream source, CancellationToken cancellationToken = default);

    ValueTask WriteAsync(Stream destination, T record, CancellationToken cancellationToken = default);
}
