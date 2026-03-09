public sealed class OutboundCdcMessage
{
    public string DatabaseName { get; set; } = string.Empty;
    public string CaptureInstance { get; set; } = string.Empty;
    public string ChangeLsnHex { get; set; } = string.Empty;
    public string KeyColumn { get; set; } = string.Empty;
    public string KeyValue { get; set; } = string.Empty;
    public string Operation { get; set; } = string.Empty;
    public Dictionary<string, object?> Detail { get; set; } = new();
    public DateTime ProcessedUtc { get; set; }
}
