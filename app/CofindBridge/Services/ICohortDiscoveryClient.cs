using Hutch.Rackit.TaskApi.Models;

namespace CofindBridge.Services;

public interface ICohortDiscoveryClient
{
    Task<AvailabilityJob?> FetchPendingTaskAsync(
        string collectionId,
        string taskApiClientId,
        string taskApiClientSecret,
        CancellationToken cancellationToken);

    Task SubmitResultAsync(
        string taskId,
        string collectionId,
        string taskApiClientId,
        string taskApiClientSecret,
        JobResult result,
        CancellationToken cancellationToken);
}
