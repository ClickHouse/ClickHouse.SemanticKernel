using System.Text.Json;
using ClickHouse.Tests.Serialization.Models;
using Xunit;

namespace ClickHouse.Tests.Serialization;

/// <summary>
/// Golden compatibility tests for System.Text.Json serialization: upgrading System.Text.Json to
/// 10.0.16 must not change the JSON produced for the records used by the library.
/// </summary>
public class JsonSerializationCompatibilityTests
{
    [Fact]
    public void Serialize_VectorRecord_ProducesUnchangedJson()
    {
        const string expected =
            "{\"key\":\"movie-1\",\"title\":\"The Matrix\",\"year\":1999,\"genres\":[\"Action\",\"Sci-Fi\"],\"score\":0.87}";

        var json = JsonSerializer.Serialize(new VectorRecordGolden());

        Assert.Equal(expected, json);

        var roundTrip = JsonSerializer.Deserialize<VectorRecordGolden>(json);
        Assert.NotNull(roundTrip);
        Assert.Equal("movie-1", roundTrip.Key);
        Assert.Equal("The Matrix", roundTrip.Title);
        Assert.Equal(1999, roundTrip.Year);
        Assert.Equal(["Action", "Sci-Fi"], roundTrip.Genres);
        Assert.Equal(0.87, roundTrip.Score);
    }

    [Fact]
    public void Serialize_RichRecord_ProducesUnchangedJson()
    {
        const string expected =
            "{\"id\":7,\"score\":12.34,\"createdAt\":\"2026-12-16T10:30:00Z\",\"labels\":[\"a\",\"b\"],\"note\":\"line\\n\\u0022quoted\\u0022\\\\citt\\u00E0\"}";

        var record = new RichRecord();
        var json = JsonSerializer.Serialize(record);

        Assert.Equal(expected, json);

        var roundTrip = JsonSerializer.Deserialize<RichRecord>(json);
        Assert.NotNull(roundTrip);
        Assert.Equal(7, roundTrip.Id);
        Assert.Equal(12.34m, roundTrip.Score);
        Assert.Equal(record.CreatedAt, roundTrip.CreatedAt);
        Assert.Equal(DateTimeKind.Utc, roundTrip.CreatedAt.Kind);
        Assert.Equal(["a", "b"], roundTrip.Labels);
        Assert.Equal(record.Note, roundTrip.Note);
        Assert.Equal("hidden", roundTrip.Internal);
    }

    [Fact]
    public void Deserialize_UnknownProperties_AreIgnored()
    {
        const string json =
            "{\"key\":\"movie-1\",\"title\":\"The Matrix\",\"year\":1999,\"genres\":[\"Action\",\"Sci-Fi\"],\"score\":0.87,\"unexpected\":{\"nested\":true}}";

        var record = JsonSerializer.Deserialize<VectorRecordGolden>(json);

        Assert.NotNull(record);
        Assert.Equal("movie-1", record.Key);
        Assert.Equal(0.87, record.Score);
    }

    [Fact]
    public void Serialize_DictionaryAndList_ProducesUnchangedJson()
    {
        var value = new Dictionary<string, object?>
        {
            ["name"] = "movie-1",
            ["tags"] = new[] { "Action", "Sci-Fi" },
            ["meta"] = new Dictionary<string, int> { ["year"] = 1999 },
            ["rating"] = null,
        };

        const string expected =
            "{\"name\":\"movie-1\",\"tags\":[\"Action\",\"Sci-Fi\"],\"meta\":{\"year\":1999},\"rating\":null}";

        Assert.Equal(expected, JsonSerializer.Serialize(value));
    }
}
