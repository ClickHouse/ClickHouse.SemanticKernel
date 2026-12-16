using System.Text.Json.Serialization;

namespace ClickHouse.Tests.Serialization.Models;

/// <summary>
/// Rich record exercising decimal, UTC DateTime, arrays, special-character escaping and JsonIgnore
/// for the System.Text.Json serialization compatibility tests.
/// </summary>
internal sealed class RichRecord
{
    [JsonPropertyName("id")]
    public int Id { get; set; } = 7;

    [JsonPropertyName("score")]
    public decimal Score { get; set; } = 12.34m;

    [JsonPropertyName("createdAt")]
    public DateTime CreatedAt { get; set; } = new DateTime(2026, 12, 16, 10, 30, 0, DateTimeKind.Utc);

    [JsonPropertyName("labels")]
    public string[] Labels { get; set; } = ["a", "b"];

    [JsonPropertyName("note")]
    public string? Note { get; set; } = "line\n\"quoted\"\\città";

    [JsonIgnore]
    public string Internal { get; set; } = "hidden";
}
