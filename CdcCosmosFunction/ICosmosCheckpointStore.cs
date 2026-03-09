public interface ICosmosCheckpointStore
{
    Task<CheckpointDocument?> GetAsync(string databaseName, string captureInstance, CancellationToken cancellationToken);

    Task UpsertAsync(CheckpointDocument checkpoint, CancellationToken cancellationToken);
}
