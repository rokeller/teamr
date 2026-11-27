using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;

namespace TeaSuite.MapReduce;

public sealed class JsonLinesFormatter<T>(JsonSerializerOptions? options = null) : IRecordFormatter<T>
{
    private static readonly byte[] Newline = "\n"u8.ToArray();

    public async IAsyncEnumerable<T> ReadAsync(
        Stream source,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(source);

        using StreamReader reader = new(
            source,
            Encoding.UTF8,
            detectEncodingFromByteOrderMarks: true,
            bufferSize: 16 * 1024,
            leaveOpen: true);

        while (await reader.ReadLineAsync(cancellationToken).ConfigureAwait(false) is { } line)
        {
            cancellationToken.ThrowIfCancellationRequested();
            T? record = JsonSerializer.Deserialize<T>(line, options) ??
                throw new InvalidDataException("A JSON Lines record cannot be null.");
            yield return record;
        }
    }

    public async ValueTask WriteAsync(
        Stream destination,
        T record,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(destination);

        await JsonSerializer.SerializeAsync(destination, record, options, cancellationToken)
            .ConfigureAwait(false);
        await destination.WriteAsync(Newline, cancellationToken).ConfigureAwait(false);
    }
}
