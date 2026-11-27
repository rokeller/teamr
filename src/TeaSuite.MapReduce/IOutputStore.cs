namespace TeaSuite.MapReduce;

public interface IOutputStore
{
    ValueTask<Stream> OpenWriteAsync(
        string partitionId,
        string segmentId,
        CancellationToken cancellationToken = default);
}
