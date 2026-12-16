using System.Text.Json.Serialization;

namespace ClickHouse.Tests.Serialization.Models;

/// <summary>
/// Golden record for the System.Text.Json serialization compatibility tests.
/// </summary>
internal sealed class VectorRecordGolden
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
