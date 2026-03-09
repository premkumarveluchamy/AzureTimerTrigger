public sealed class CdcSettings
{
    public List<DatabaseConfig> Databases { get; set; } = new();
}

public sealed class DatabaseConfig
{
    public string Name { get; set; } = string.Empty;
    public string ConnectionString { get; set; } = string.Empty;
    public bool UseManagedIdentity { get; set; } = true;
    public List<CaptureItemConfig> CaptureItems { get; set; } = new();
}

public sealed class CaptureItemConfig
{
    public string CaptureInstance { get; set; } = string.Empty;
    public string KeyColumn { get; set; } = string.Empty;
    public string ViewName { get; set; } = string.Empty;
    public string ViewKeyColumn { get; set; } = string.Empty;
}
