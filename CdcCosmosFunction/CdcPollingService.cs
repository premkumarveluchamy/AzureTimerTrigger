using System.Data;
using System.Text;
using System.Text.Json;
using Azure.Core;
using Azure.Identity;
using Azure.Messaging.ServiceBus;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

public sealed class CdcPollingService
{
    private readonly CdcSettings _settings;
    private readonly ServiceBusClient _serviceBusClient;
    private readonly IConfiguration _configuration;
    private readonly ICosmosCheckpointStore _checkpointStore;
    private readonly ILogger<CdcPollingService> _logger;
    private readonly TokenCredential _credential = new DefaultAzureCredential();

    public CdcPollingService(
        IOptions<CdcSettings> options,
        ServiceBusClient serviceBusClient,
        IConfiguration configuration,
        ICosmosCheckpointStore checkpointStore,
        ILogger<CdcPollingService> logger)
    {
        _settings = options.Value;
        _serviceBusClient = serviceBusClient;
        _configuration = configuration;
        _checkpointStore = checkpointStore;
        _logger = logger;
    }

    public async Task ProcessAllDatabasesAsync(CancellationToken cancellationToken)
    {
        if (_settings.Databases.Count == 0)
        {
            _logger.LogWarning("No databases configured under CdcSettings:Databases.");
            return;
        }

        var queueName = _configuration["ServiceBusQueueName"]
                        ?? throw new InvalidOperationException("ServiceBusQueueName is missing.");

        await using var sender = _serviceBusClient.CreateSender(queueName);

        foreach (var db in _settings.Databases)
        {
            _logger.LogInformation("Processing database {DatabaseName}", db.Name);

            await using var conn = await CreateOpenConnectionAsync(db, cancellationToken);

            foreach (var item in db.CaptureItems)
            {
                try
                {
                    await ProcessCaptureInstanceAsync(conn, sender, db, item, cancellationToken);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex,
                        "Error processing {DatabaseName}/{CaptureInstance}",
                        db.Name,
                        item.CaptureInstance);
                }
            }
        }
    }

    private async Task<SqlConnection> CreateOpenConnectionAsync(DatabaseConfig db, CancellationToken cancellationToken)
    {
        var conn = new SqlConnection(db.ConnectionString);

        if (db.UseManagedIdentity)
        {
            var token = await _credential.GetTokenAsync(
                new TokenRequestContext(new[] { "https://database.windows.net/.default" }),
                cancellationToken);

            conn.AccessToken = token.Token;
        }

        await conn.OpenAsync(cancellationToken);
        return conn;
    }

    private async Task ProcessCaptureInstanceAsync(
        SqlConnection conn,
        ServiceBusSender sender,
        DatabaseConfig db,
        CaptureItemConfig item,
        CancellationToken cancellationToken)
    {
        var checkpoint = await _checkpointStore.GetAsync(db.Name, item.CaptureInstance, cancellationToken);

        var minLsn = await GetMinLsnAsync(conn, item.CaptureInstance, cancellationToken);
        var maxLsn = await GetMaxLsnAsync(conn, cancellationToken);

        byte[] fromLsn;

        if (string.IsNullOrWhiteSpace(checkpoint?.LastStartLsnHex))
        {
            fromLsn = minLsn;
        }
        else
        {
            var savedLsn = HexToBytes(checkpoint.LastStartLsnHex);
            fromLsn = await IncrementLsnAsync(conn, savedLsn, cancellationToken);

            if (CompareLsn(fromLsn, minLsn) < 0)
            {
                fromLsn = minLsn;
            }
        }

        if (CompareLsn(fromLsn, maxLsn) > 0)
        {
            _logger.LogInformation("No work for {DatabaseName}/{CaptureInstance}", db.Name, item.CaptureInstance);
            return;
        }

        var changes = await ReadChangedKeysAsync(conn, item, fromLsn, maxLsn, cancellationToken);

        if (changes.Count == 0)
        {
            await SaveCheckpointAsync(db.Name, item.CaptureInstance, maxLsn, cancellationToken);
            return;
        }

        foreach (var change in changes)
        {
            var detail = await ReadViewRecordAsync(conn, item, change.KeyValue, cancellationToken);

            if (detail is null)
            {
                _logger.LogWarning("Detail not found in {ViewName} for key {KeyValue}", item.ViewName, change.KeyValue);
                continue;
            }

            var payload = new OutboundCdcMessage
            {
                DatabaseName = db.Name,
                CaptureInstance = item.CaptureInstance,
                ChangeLsnHex = ToHex(change.StartLsn),
                KeyColumn = item.KeyColumn,
                KeyValue = change.KeyValue,
                Operation = change.Operation,
                Detail = detail,
                ProcessedUtc = DateTime.UtcNow
            };

            var json = JsonSerializer.Serialize(payload);

            var message = new ServiceBusMessage(Encoding.UTF8.GetBytes(json))
            {
                ContentType = "application/json",
                Subject = item.CaptureInstance,
                MessageId = $"{db.Name}:{item.CaptureInstance}:{payload.ChangeLsnHex}:{change.KeyValue}"
            };

            message.ApplicationProperties["database"] = db.Name;
            message.ApplicationProperties["captureInstance"] = item.CaptureInstance;
            message.ApplicationProperties["operation"] = change.Operation;
            message.ApplicationProperties["keyValue"] = change.KeyValue;

            await sender.SendMessageAsync(message, cancellationToken);
        }

        await SaveCheckpointAsync(db.Name, item.CaptureInstance, maxLsn, cancellationToken);

        _logger.LogInformation(
            "Completed {DatabaseName}/{CaptureInstance}. Sent {Count} messages.",
            db.Name,
            item.CaptureInstance,
            changes.Count);
    }

    private async Task SaveCheckpointAsync(
        string databaseName,
        string captureInstance,
        byte[] lsn,
        CancellationToken cancellationToken)
    {
        var checkpoint = new CheckpointDocument
        {
            Id = CosmosCheckpointStore.BuildId(databaseName, captureInstance),
            PartitionKey = databaseName,
            DatabaseName = databaseName,
            CaptureInstance = captureInstance,
            LastStartLsnHex = ToHex(lsn),
            LastProcessedAtUtc = DateTime.UtcNow
        };

        await _checkpointStore.UpsertAsync(checkpoint, cancellationToken);
    }

    private async Task<byte[]> GetMinLsnAsync(
        SqlConnection conn,
        string captureInstance,
        CancellationToken cancellationToken)
    {
        const string sql = "SELECT sys.fn_cdc_get_min_lsn(@CaptureInstance);";

        await using var cmd = new SqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("@CaptureInstance", captureInstance);

        var result = await cmd.ExecuteScalarAsync(cancellationToken);
        return result as byte[] ?? throw new InvalidOperationException("Unable to read CDC min LSN.");
    }

    private async Task<byte[]> GetMaxLsnAsync(SqlConnection conn, CancellationToken cancellationToken)
    {
        const string sql = "SELECT sys.fn_cdc_get_max_lsn();";

        await using var cmd = new SqlCommand(sql, conn);
        var result = await cmd.ExecuteScalarAsync(cancellationToken);
        return result as byte[] ?? throw new InvalidOperationException("Unable to read CDC max LSN.");
    }

    private async Task<byte[]> IncrementLsnAsync(SqlConnection conn, byte[] lsn, CancellationToken cancellationToken)
    {
        const string sql = "SELECT sys.fn_cdc_increment_lsn(@Lsn);";

        await using var cmd = new SqlCommand(sql, conn);
        cmd.Parameters.Add("@Lsn", SqlDbType.VarBinary, 10).Value = lsn;

        var result = await cmd.ExecuteScalarAsync(cancellationToken);
        return result as byte[] ?? throw new InvalidOperationException("Unable to increment CDC LSN.");
    }

    private async Task<List<CdcChangedKey>> ReadChangedKeysAsync(
        SqlConnection conn,
        CaptureItemConfig item,
        byte[] fromLsn,
        byte[] toLsn,
        CancellationToken cancellationToken)
    {
        var captureInstance = ValidateObjectName(item.CaptureInstance);
        var keyColumn = EscapeIdentifier(item.KeyColumn);

        var sql = $@"
SELECT DISTINCT
    c.__$start_lsn,
    c.__$operation,
    CAST(c.[{keyColumn}] AS nvarchar(4000)) AS KeyValue
FROM cdc.fn_cdc_get_all_changes_{captureInstance}(@from_lsn, @to_lsn, 'all') AS c
WHERE c.[{keyColumn}] IS NOT NULL
  AND c.__$operation IN (1, 2, 4);";

        await using var cmd = new SqlCommand(sql, conn);
        cmd.Parameters.Add("@from_lsn", SqlDbType.VarBinary, 10).Value = fromLsn;
        cmd.Parameters.Add("@to_lsn", SqlDbType.VarBinary, 10).Value = toLsn;

        var results = new List<CdcChangedKey>();

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            results.Add(new CdcChangedKey
            {
                StartLsn = (byte[])reader["__$start_lsn"],
                Operation = OperationName(Convert.ToInt32(reader["__$operation"])),
                KeyValue = Convert.ToString(reader["KeyValue"]) ?? string.Empty
            });
        }

        return results;
    }

    private async Task<Dictionary<string, object?>?> ReadViewRecordAsync(
        SqlConnection conn,
        CaptureItemConfig item,
        string keyValue,
        CancellationToken cancellationToken)
    {
        var viewName = ValidateMultipartObjectName(item.ViewName);
        var viewKeyColumn = EscapeIdentifier(item.ViewKeyColumn);

        var sql = $@"
SELECT *
FROM {viewName}
WHERE CAST([{viewKeyColumn}] AS nvarchar(4000)) = @KeyValue;";

        await using var cmd = new SqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("@KeyValue", keyValue);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);

        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var result = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < reader.FieldCount; i++)
        {
            result[reader.GetName(i)] = await reader.IsDBNullAsync(i, cancellationToken) ? null : reader.GetValue(i);
        }

        return result;
    }

    private static string OperationName(int operation) => operation switch
    {
        1 => "delete",
        2 => "insert",
        4 => "update_after",
        3 => "update_before",
        _ => "unknown"
    };

    private static string EscapeIdentifier(string value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new ArgumentException("Identifier cannot be empty.");
        }

        return value.Replace("]", "]]", StringComparison.Ordinal);
    }

    private static string ValidateObjectName(string value)
    {
        if (string.IsNullOrWhiteSpace(value) || !value.All(ch => char.IsLetterOrDigit(ch) || ch == '_'))
        {
            throw new ArgumentException($"Invalid object name: {value}");
        }

        return value;
    }

    private static string ValidateMultipartObjectName(string value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new ArgumentException("Object name cannot be empty.");
        }

        var parts = value.Split('.', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        if (parts.Length is < 1 or > 3)
        {
            throw new ArgumentException($"Invalid multipart object name: {value}");
        }

        return string.Join('.', parts.Select(p => $"[{EscapeIdentifier(p)}]"));
    }

    private static string ToHex(byte[] bytes) => Convert.ToHexString(bytes);

    private static byte[] HexToBytes(string hex) => Convert.FromHexString(hex);

    private static int CompareLsn(byte[] left, byte[] right)
    {
        for (var i = 0; i < Math.Min(left.Length, right.Length); i++)
        {
            if (left[i] < right[i]) return -1;
            if (left[i] > right[i]) return 1;
        }

        if (left.Length == right.Length) return 0;
        return left.Length < right.Length ? -1 : 1;
    }
}
