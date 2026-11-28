using System.Text;

namespace TeaSuite.MapReduce;

public sealed class CsvLinesFormatterTests
{
    [Fact]
    public async Task ReadAsync_ParsesQuotedFieldsAndEmbeddedNewlines()
    {
        CsvLinesFormatter<string[]> formatter = new(
            null,
            fields => fields.ToArray(),
            record => record);
        await using MemoryStream source = new(Encoding.UTF8.GetBytes(
            "plain,\"comma, field\",\"escaped \"\"quote\"\"\",\"line one\r\nline two\"\r\n"));

        List<string[]> records = await ReadAllAsync(
            formatter,
            source,
            TestContext.Current.CancellationToken);

        Assert.Equal(
            ["plain", "comma, field", "escaped \"quote\"", "line one\r\nline two"],
            Assert.Single(records));
    }

    [Fact]
    public async Task ReadAsync_CanIgnoreFirstCsvRecordAsHeader()
    {
        string[] parsedHeader = [];
        CsvLinesFormatter<string[]> formatter = new(
            fields => parsedHeader = fields.ToArray(),
            fields => fields.ToArray(),
            record => record,
            hasHeaderRecord: true);
        await using MemoryStream source = new(Encoding.UTF8.GetBytes(
            "\"column\r\nname\",value\r\nactual,record\r\n"));

        List<string[]> records = await ReadAllAsync(
            formatter,
            source,
            TestContext.Current.CancellationToken);

        Assert.Equal(["column\r\nname", "value"], parsedHeader);
        Assert.Equal([["actual", "record"]], records);
    }

    [Fact]
    public async Task WriteAsync_EscapesFieldsAndCanRoundTrip()
    {
        CsvLinesFormatter<string[]> formatter = new(
            null,
            fields => fields.ToArray(),
            record => record);
        string[] record = ["plain", "comma, field", "escaped \"quote\"", "line one\nline two", null!];
        await using MemoryStream destination = new();

        await formatter.WriteAsync(destination, record, TestContext.Current.CancellationToken);

        Assert.Equal(
            "plain,\"comma, field\",\"escaped \"\"quote\"\"\",\"line one\nline two\",\r\n",
            Encoding.UTF8.GetString(destination.ToArray()));
        destination.Position = 0;
        List<string[]> parsed = await ReadAllAsync(
            formatter,
            destination,
            TestContext.Current.CancellationToken);
        Assert.Equal(
            ["plain", "comma, field", "escaped \"quote\"", "line one\nline two", ""],
            Assert.Single(parsed));
    }

    [Fact]
    public async Task ReadAsync_RejectsMalformedQuotedFields()
    {
        CsvLinesFormatter<string[]> formatter = new(
            null,
            fields => fields.ToArray(),
            record => record);
        await using MemoryStream source = new(Encoding.UTF8.GetBytes("\"unterminated"));

        await Assert.ThrowsAsync<InvalidDataException>(async () =>
        {
            await foreach (string[] _ in formatter.ReadAsync(
                               source,
                               TestContext.Current.CancellationToken))
            {
            }
        });
    }

    private static async Task<List<T>> ReadAllAsync<T>(
        IRecordFormatter<T> formatter,
        Stream source,
        CancellationToken cancellationToken)
    {
        List<T> records = [];
        await foreach (T record in formatter.ReadAsync(source, cancellationToken))
        {
            records.Add(record);
        }

        return records;
    }
}
