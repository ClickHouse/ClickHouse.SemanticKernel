using System.Text.Json;
using ClickHouse.ConformanceTests.Serialization.Models;
using ClickHouse.ConformanceTests.Support;
using ClickHouse.Driver;
using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.Utility;
using Xunit;

namespace ClickHouse.ConformanceTests.Serialization;

/// <summary>
/// End-to-end golden compatibility test: the record JSON must be serialized and deserialized
/// unchanged after a round-trip through a real ClickHouse container via ClickHouse.Driver.
/// </summary>
public sealed class JsonSerializationE2ECompatibilityTests : IClassFixture<ClickHouseFixture>
{
    private const string ExpectedGoldenJson =
        "{\"key\":\"movie-1\",\"title\":\"The Matrix\",\"year\":1999,\"genres\":[\"Action\",\"Sci-Fi\"],\"score\":0.87}";

    private readonly ClickHouseFixture _fixture;

    public JsonSerializationE2ECompatibilityTests(ClickHouseFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task RecordJson_RoundtripThroughClickHouse_PreservesGoldenPayload()
    {
        var json = JsonSerializer.Serialize(new E2EVectorRecord());
        Assert.Equal(ExpectedGoldenJson, json);

        var client = new ClickHouseClient(ClickHouseTestStore.Instance.ConnectionString);
        var table = $"e2e_stj_golden_{Guid.NewGuid():N}";

        try
        {
            await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (id UInt32, data String) ENGINE = Memory");

            var insertParameters = new ClickHouseParameterCollection();
            insertParameters.AddParameter("payload", json);
            await client.ExecuteNonQueryAsync($"INSERT INTO {table} (id, data) VALUES (1, {{payload:String}})", insertParameters);

            var storedJson = (string)await client.ExecuteScalarAsync($"SELECT data FROM {table} LIMIT 1");
            Assert.Equal(ExpectedGoldenJson, storedJson);

            var roundTrip = JsonSerializer.Deserialize<E2EVectorRecord>(storedJson);
            Assert.NotNull(roundTrip);
            Assert.Equal("movie-1", roundTrip!.Key);
            Assert.Equal("The Matrix", roundTrip.Title);
            Assert.Equal(1999, roundTrip.Year);
            Assert.Equal(["Action", "Sci-Fi"], roundTrip.Genres);
            Assert.Equal(0.87, roundTrip.Score);
        }
        finally
        {
            await client.ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {table}");
        }
    }
}
