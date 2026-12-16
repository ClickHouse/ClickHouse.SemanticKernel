using System.Text.Json.Serialization;

namespace ClickHouse.ConformanceTests.Serialization.Models;

/// <summary>
/// Golden record for the end-to-end System.Text.Json serialization compatibility test.
/// </summary>
internal sealed class E2EVectorRecord
{
    [JsonPropertyName("key")]
    public string Key { get; set; } = "movie-1";

    [JsonPropertyName("title")]
    public string Title { get; set; } = "The Matrix";

    [JsonPropertyName("year")]
    public int Year { get; set; } = 1999;

    [JsonPropertyName("genres")]
    public string[] Genres { get; set; } = ["Action", "Sci-Fi"];

    [JsonPropertyName("score")]
    public double Score { get; set; } = 0.87;
}
