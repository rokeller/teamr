namespace TeaSuite.MapReduce;

public interface IInputStore
{
    IAsyncEnumerable<Stream> OpenReadAsync(CancellationToken cancellationToken = default);
}
