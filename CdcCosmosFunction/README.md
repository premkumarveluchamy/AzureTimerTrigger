# CdcCosmosFunction

Azure Function (timer-triggered) that:

- reads changes from CDC in Azure SQL Managed Instance
- stores checkpoints in Cosmos DB
- queries a view to fetch the full row details
- sends messages to an Azure Service Bus queue
- supports multiple source databases from configuration

## Main files

- `Program.cs` - dependency injection and startup
- `CdcTimerFunction.cs` - timer trigger function
- `CdcPollingService.cs` - CDC polling, detail lookup, and Service Bus publishing
- `CosmosCheckpointStore.cs` - Cosmos DB checkpoint store
- `local.settings.json` - sample configuration

## Cosmos DB checkpoint document example

```json
{
  "id": "SalesDb|dbo_Orders",
  "partitionKey": "SalesDb",
  "databaseName": "SalesDb",
  "captureInstance": "dbo_Orders",
  "lastStartLsnHex": "0000002A000001D40004",
  "lastProcessedAtUtc": "2026-03-08T16:00:00Z"
}
```

## Notes

- Replace the sample endpoints and database names before deployment.
- The function assumes the CDC capture instances already exist in SQL MI.
- The source database remains read-only because checkpoints are written to Cosmos DB instead of SQL.
- Duplicate delivery is possible if Service Bus send succeeds and checkpoint save fails; consumers should be idempotent.
