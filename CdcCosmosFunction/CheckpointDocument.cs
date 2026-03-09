using System.Text.Json.Serialization;

public sealed class CheckpointDocument
{
    [JsonPropertyName("id")]
    public string Id { get; set; } = string.Empty;

    [JsonPropertyName("partitionKey")]
    public string PartitionKey { get; set; } = string.Empty;

    [JsonPropertyName("databaseName")]
    public string DatabaseName { get; set; } = string.Empty;

    [JsonPropertyName("captureInstance")]
    public string CaptureInstance { get; set; } = string.Empty;

    [JsonPropertyName("lastStartLsnHex")]
    public string? LastStartLsnHex { get; set; }

    [JsonPropertyName("lastProcessedAtUtc")]
    public DateTime? LastProcessedAtUtc { get; set; }
}
