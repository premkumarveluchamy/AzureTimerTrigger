using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.Configuration;

public sealed class CosmosCheckpointStore : ICosmosCheckpointStore
{
    private readonly Container _container;

    public CosmosCheckpointStore(CosmosClient cosmosClient, IConfiguration configuration)
    {
        var databaseName = configuration["CosmosDbDatabaseName"]
                           ?? throw new InvalidOperationException("CosmosDbDatabaseName is missing.");
        var containerName = configuration["CosmosDbContainerName"]
                            ?? throw new InvalidOperationException("CosmosDbContainerName is missing.");

        _container = cosmosClient.GetContainer(databaseName, containerName);
    }

    public async Task<CheckpointDocument?> GetAsync(
        string databaseName,
        string captureInstance,
        CancellationToken cancellationToken)
    {
        var id = BuildId(databaseName, captureInstance);
        var partitionKey = new PartitionKey(databaseName);

        try
        {
            var response = await _container.ReadItemAsync<CheckpointDocument>(
                id,
                partitionKey,
                cancellationToken: cancellationToken);

            return response.Resource;
        }
        catch (CosmosException ex) when (ex.StatusCode == System.Net.HttpStatusCode.NotFound)
        {
            return null;
        }
    }

    public async Task UpsertAsync(CheckpointDocument checkpoint, CancellationToken cancellationToken)
    {
        await _container.UpsertItemAsync(
            checkpoint,
            new PartitionKey(checkpoint.PartitionKey),
            cancellationToken: cancellationToken);
    }

    public static string BuildId(string databaseName, string captureInstance)
        => $"{databaseName}|{captureInstance}";
}
