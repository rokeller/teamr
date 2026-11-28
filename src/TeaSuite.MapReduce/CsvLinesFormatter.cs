using System.Runtime.CompilerServices;
using System.Text;

namespace TeaSuite.MapReduce;

/// <summary>
/// Reads and writes UTF-8 CSV records, including quoted fields and embedded newlines.
/// </summary>
/// <typeparam name="T">
/// The record type handled by the formatter.
/// </typeparam>
/// <remarks>
/// Callers provide the mapping between records and fields because CSV does not
/// define a standard mapping to .NET members. Headers are skipped when reading
/// if requested, but are never written. Null fields are written as empty fields.
/// </remarks>
public sealed class CsvLinesFormatter<T> : IRecordFormatter<T>
{
    private static readonly byte[] RecordTerminator = "\r\n"u8.ToArray();
    private static readonly UTF8Encoding Utf8WithoutBom = new(encoderShouldEmitUTF8Identifier: false);

    private readonly Action<IReadOnlyList<string>>? _parseHeader;
    private readonly Func<IReadOnlyList<string>, T> _parseRecord;
    private readonly Func<T, IEnumerable<string?>> _formatRecord;

    /// <summary>
    /// Initializes a CSV formatter with record conversion functions.
    /// </summary>
    /// <param name="parseHeader">
    /// Notifies of a parsed CSV file header.
    /// </param>
    /// <param name="parseRecord">
    /// Converts parsed fields into a record.
    /// </param>
    /// <param name="formatRecord">
    /// Converts a record into fields.
    /// </param>
    /// <param name="hasHeaderRecord">
    /// Whether to the first CSV record is a header.
    /// </param>
    public CsvLinesFormatter(
        Action<IReadOnlyList<string>>? parseHeader,
        Func<IReadOnlyList<string>, T> parseRecord,
        Func<T, IEnumerable<string?>> formatRecord,
        bool hasHeaderRecord = false)
    {
        ArgumentNullException.ThrowIfNull(parseRecord);
        ArgumentNullException.ThrowIfNull(formatRecord);

        _parseHeader = parseHeader;
        _parseRecord = parseRecord;
        _formatRecord = formatRecord;
        HasHeaderRecord = hasHeaderRecord;
    }

    /// <summary>
    /// Gets whether the first CSV record is a header.
    /// </summary>
    public bool HasHeaderRecord { get; }

    /// <inheritdoc />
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
        CsvCharacterReader csvReader = new(reader);

        if (HasHeaderRecord)
        {
            List<string>? header = await ReadRecordAsync(csvReader, cancellationToken)
                .ConfigureAwait(false);
            if (header is null)
            {
                yield break;
            }
            if (_parseHeader is not null)
            {
                _parseHeader(header);
            }
        }

        while (await ReadRecordAsync(csvReader, cancellationToken).ConfigureAwait(false) is { } fields)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return _parseRecord(fields);
        }
    }

    /// <inheritdoc />
    public async ValueTask WriteAsync(
        Stream destination,
        T record,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(destination);
        cancellationToken.ThrowIfCancellationRequested();

        StringBuilder row = new();
        bool firstField = true;
        foreach (string? field in _formatRecord(record))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!firstField)
            {
                row.Append(',');
            }

            AppendEscapedField(row, field ?? String.Empty);
            firstField = false;
        }

        byte[] content = Utf8WithoutBom.GetBytes(row.ToString());
        await destination.WriteAsync(content, cancellationToken).ConfigureAwait(false);
        await destination.WriteAsync(RecordTerminator, cancellationToken).ConfigureAwait(false);
    }

    private static void AppendEscapedField(StringBuilder row, string field)
    {
        if (field.IndexOfAny([',', '"', '\r', '\n']) < 0)
        {
            row.Append(field);
            return;
        }

        row.Append('"');
        foreach (char character in field)
        {
            if (character == '"')
            {
                row.Append("\"\"");
            }
            else
            {
                row.Append(character);
            }
        }

        row.Append('"');
    }

    private static async ValueTask<List<string>?> ReadRecordAsync(
        CsvCharacterReader reader,
        CancellationToken cancellationToken)
    {
        List<string> fields = [];
        StringBuilder field = new();
        bool insideQuotedField = false;
        bool quoteClosed = false;
        bool hasRecordContent = false;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int value = await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            if (value < 0)
            {
                if (insideQuotedField)
                {
                    throw new InvalidDataException("A quoted CSV field was not terminated.");
                }

                if (!hasRecordContent)
                {
                    return null;
                }

                fields.Add(field.ToString());
                return fields;
            }

            char character = (char)value;
            hasRecordContent = true;

            if (insideQuotedField)
            {
                if (character != '"')
                {
                    field.Append(character);
                    continue;
                }

                int next = await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
                if (next == '"')
                {
                    field.Append('"');
                }
                else
                {
                    insideQuotedField = false;
                    quoteClosed = true;
                    if (next >= 0)
                    {
                        reader.Unread(next);
                    }
                }

                continue;
            }

            if (quoteClosed)
            {
                if (character == ',')
                {
                    fields.Add(field.ToString());
                    field.Clear();
                    quoteClosed = false;
                    continue;
                }

                if (character is '\r' or '\n')
                {
                    await ConsumeLineFeedAfterCarriageReturnAsync(reader, character, cancellationToken)
                        .ConfigureAwait(false);
                    fields.Add(field.ToString());
                    return fields;
                }

                throw new InvalidDataException("Unexpected character after a quoted CSV field.");
            }

            if (character == ',')
            {
                fields.Add(field.ToString());
                field.Clear();
            }
            else if (character == '"')
            {
                if (field.Length != 0)
                {
                    throw new InvalidDataException("A quote may only begin an empty CSV field.");
                }

                insideQuotedField = true;
            }
            else if (character is '\r' or '\n')
            {
                await ConsumeLineFeedAfterCarriageReturnAsync(reader, character, cancellationToken)
                    .ConfigureAwait(false);
                fields.Add(field.ToString());
                return fields;
            }
            else
            {
                field.Append(character);
            }
        }
    }

    private static async ValueTask ConsumeLineFeedAfterCarriageReturnAsync(
        CsvCharacterReader reader,
        char character,
        CancellationToken cancellationToken)
    {
        if (character != '\r')
        {
            return;
        }

        int next = await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        if (next >= 0 && next != '\n')
        {
            reader.Unread(next);
        }
    }

    private sealed class CsvCharacterReader(TextReader reader)
    {
        private readonly char[] _buffer = new char[16 * 1024];
        private int _bufferOffset;
        private int _bufferLength;
        private int _unreadValue = -1;

        public async ValueTask<int> ReadAsync(CancellationToken cancellationToken)
        {
            if (_unreadValue >= 0)
            {
                int value = _unreadValue;
                _unreadValue = -1;
                return value;
            }

            if (_bufferOffset == _bufferLength)
            {
                _bufferLength = await reader.ReadAsync(_buffer.AsMemory(), cancellationToken)
                    .ConfigureAwait(false);
                _bufferOffset = 0;
                if (_bufferLength == 0)
                {
                    return -1;
                }
            }

            return _buffer[_bufferOffset++];
        }

        public void Unread(int value)
        {
            if (_unreadValue >= 0)
            {
                throw new InvalidOperationException("Only one character can be unread at a time.");
            }

            _unreadValue = value;
        }
    }
}
