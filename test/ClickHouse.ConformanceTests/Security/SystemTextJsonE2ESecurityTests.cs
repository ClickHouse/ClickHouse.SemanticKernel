using System.Diagnostics;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using ClickHouse.ConformanceTests.Security.Models;
using ClickHouse.ConformanceTests.Support;
using ClickHouse.Driver;
using ClickHouse.Driver.ADO.Parameters;
using ClickHouse.Driver.Utility;
using Xunit;

namespace ClickHouse.ConformanceTests.Security;

/// <summary>
/// End-to-end regression guards for the System.Text.Json security fixes released in 10.0.16, pulled in
/// transitively through ClickHouse.Driver. The JSON payload is stored in and read back from a real
/// ClickHouse container before being handed to System.Text.Json.
/// Advisories: GHSA-mr7c-36pq-2g89 (https://github.com/advisories/GHSA-mr7c-36pq-2g89) and
/// GHSA-jhxf-6qff-p2jg (https://github.com/advisories/GHSA-jhxf-6qff-p2jg).
/// </summary>
public sealed class SystemTextJsonE2ESecurityTests : IClassFixture<ClickHouseFixture>
{
    private readonly ClickHouseFixture _fixture;

    public SystemTextJsonE2ESecurityTests(ClickHouseFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task ClickHouseRoundtrip_LongUnknownPropertyName_IsNotCachedInTypeMetadata()
    {
        var client = new ClickHouseClient(ClickHouseTestStore.Instance.ConnectionString);
        var table = $"e2e_stj_cache_{Guid.NewGuid():N}";
        var longName = new string('x', 1000);
        var payload = "{\"" + longName + "\":1,\"Value\":42}";

        try
        {
            await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (id UInt32, data String) ENGINE = Memory");

            var insertParameters = new ClickHouseParameterCollection();
            insertParameters.AddParameter("payload", payload);
            await client.ExecuteNonQueryAsync($"INSERT INTO {table} (id, data) VALUES (1, {{payload:String}})", insertParameters);

            var storedJson = (string)await client.ExecuteScalarAsync($"SELECT data FROM {table} LIMIT 1");

            // Warm up the type metadata cache with a declared property.
            _ = JsonSerializer.Deserialize<E2ESecurityProbe>("{\"Value\":1}");
            var typeInfo = JsonSerializerOptions.Default.GetTypeInfo(typeof(E2ESecurityProbe));
            var initialCacheSize = GetPropertyCacheSize(typeInfo);

            var result = JsonSerializer.Deserialize<E2ESecurityProbe>(storedJson);

            Assert.NotNull(result);
            Assert.Equal(42, result!.Value);
            Assert.Equal(initialCacheSize, GetPropertyCacheSize(typeInfo));
        }
        finally
        {
            await client.ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {table}");
        }
    }

    [Fact]
    public async Task ClickHouseRoundtrip_OverDeepJson_IsRejectedQuickly()
    {
        const int maxDepth = 64;
        var allowed = new string('[', maxDepth) + new string(']', maxDepth);
        var tooDeep = new string('[', maxDepth + 1) + new string(']', maxDepth + 1);

        var client = new ClickHouseClient(ClickHouseTestStore.Instance.ConnectionString);
        var table = $"e2e_stj_depth_{Guid.NewGuid():N}";

        try
        {
            await client.ExecuteNonQueryAsync($"CREATE TABLE {table} (id UInt32, data String) ENGINE = Memory");

            var insertParameters = new ClickHouseParameterCollection();
            insertParameters.AddParameter("allowed", allowed);
            insertParameters.AddParameter("tooDeep", tooDeep);
            await client.ExecuteNonQueryAsync(
                $"INSERT INTO {table} (id, data) VALUES (1, {{allowed:String}}), (2, {{tooDeep:String}})",
                insertParameters);

            using var reader = await client.ExecuteReaderAsync($"SELECT id, data FROM {table} ORDER BY id");

            Assert.True(reader.Read());
            using var allowedDocument = JsonDocument.Parse(reader.GetString(1));

            Assert.True(reader.Read());
            var storedTooDeep = reader.GetString(1);

            var stopwatch = Stopwatch.StartNew();
            Assert.ThrowsAny<JsonException>(() => JsonDocument.Parse(storedTooDeep).Dispose());
            stopwatch.Stop();

            Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(5),
                "Over-deep JSON read back from ClickHouse must be rejected without excessive CPU work (GHSA-jhxf-6qff-p2jg).");
        }
        finally
        {
            await client.ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {table}");
        }
    }

    private static int GetPropertyCacheSize(JsonTypeInfo typeInfo)
    {
        // System.Text.Json does not expose the unmatched-property-name cache publicly; the private
        // _utf8PropertyCache array on JsonTypeInfo grows by one entry per cached unknown name.
        var field = typeof(JsonTypeInfo).GetField("_utf8PropertyCache", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("System.Text.Json internals changed: JsonTypeInfo._utf8PropertyCache was not found.");
        return ((Array)field.GetValue(typeInfo)!).Length;
    }
}
