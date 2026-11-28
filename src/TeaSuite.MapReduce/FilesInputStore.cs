using System.Runtime.CompilerServices;

namespace TeaSuite.MapReduce;

/// <summary>
/// Opens files as readable input streams for a MapReduce run.
/// </summary>
/// <param name="files">
/// The files to read, in the order they should be processed.
/// </param>
public class FilesInputStore(IEnumerable<FileInfo> files) : IInputStore
{
    /// <inheritdoc/>
    public async IAsyncEnumerable<Stream> OpenReadAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        foreach (FileInfo file in files)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return file.OpenRead();
        }
    }
}
