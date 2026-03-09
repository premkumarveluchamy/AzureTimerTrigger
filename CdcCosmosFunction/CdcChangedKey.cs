public sealed class CdcChangedKey
{
    public byte[] StartLsn { get; set; } = Array.Empty<byte>();
    public string Operation { get; set; } = string.Empty;
    public string KeyValue { get; set; } = string.Empty;
}
