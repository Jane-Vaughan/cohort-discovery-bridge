using System.Text.Json;
using CofindBridge.Configuration;
using Hutch.Rackit.TaskApi.Models;
using Microsoft.Extensions.Options;

namespace CofindBridge.Services;

public sealed class CohortDiscoveryPollingWorker : BackgroundService
{
    private static readonly TimeSpan SupervisorInterval = TimeSpan.FromSeconds(15);

    private readonly ICohortDiscoveryClient _client;
    private readonly BridgeOptions _options;
    private readonly ILogger<CohortDiscoveryPollingWorker> _logger;
    private readonly ITesSubmissionService _tesSubmissionService;
    private readonly IServiceScopeFactory _serviceScopeFactory;

    private readonly Dictionary<string, (CancellationTokenSource Cts, Task Task)> _runningLoops = new();

    public CohortDiscoveryPollingWorker(
        ICohortDiscoveryClient client,
        IOptions<BridgeOptions> options,
        ILogger<CohortDiscoveryPollingWorker> logger,
        ITesSubmissionService tesSubmissionService,
        IServiceScopeFactory serviceScopeFactory)
    {
        _client = client;
        _options = options.Value;
        _logger = logger;
        _tesSubmissionService = tesSubmissionService;
        _serviceScopeFactory = serviceScopeFactory;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ReconcileAsync(stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed reconciling active collection polling loops");
            }

            try
            {
                await Task.Delay(SupervisorInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }

        foreach ((CancellationTokenSource cts, _) in _runningLoops.Values)
        {
            cts.Cancel();
        }

        await Task.WhenAll(_runningLoops.Values.Select(x => x.Task));
    }

    private async Task ReconcileAsync(CancellationToken stoppingToken)
    {
        using IServiceScope scope = _serviceScopeFactory.CreateScope();
        ICollectionStore store = scope.ServiceProvider.GetRequiredService<ICollectionStore>();

        IReadOnlyList<PollingTarget> enabled = await store.GetEnabledCollectionsAsync(stoppingToken);
        HashSet<string> enabledIds = enabled.Select(c => c.CollectionId).ToHashSet();

        // Stop loops for collections that are no longer enabled (disabled or removed)
        foreach (string collectionId in _runningLoops.Keys.Where(id => !enabledIds.Contains(id)).ToList())
        {
            (CancellationTokenSource cts, Task task) = _runningLoops[collectionId];
            cts.Cancel();
            await task;
            cts.Dispose();
            _runningLoops.Remove(collectionId);

            _logger.LogInformation("Stopped polling loop for collection {CollectionId}", collectionId);
        }

        // Start loops for newly-enabled collections
        foreach (PollingTarget collection in enabled)
        {
            if (_runningLoops.ContainsKey(collection.CollectionId)) continue;

            CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            Task task = PollCollectionAsync(collection.CollectionId, collection.TreName, collection.TaskApiClientId, collection.TaskApiClientSecret, cts.Token);
            _runningLoops[collection.CollectionId] = (cts, task);

            _logger.LogInformation("Started polling loop for collection {CollectionId} (TRE {TreName})", collection.CollectionId, collection.TreName);
        }
    }

    private async Task PollCollectionAsync(string collectionId, string treName, string taskApiClientId, string taskApiClientSecret, CancellationToken stoppingToken)
    {
        _logger.LogInformation("Polling for Collection: {CollectionId}", collectionId);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var job = await _client.FetchPendingTaskAsync(
                    collectionId,
                    taskApiClientId,
                    taskApiClientSecret,
                    stoppingToken);

                if (job is not null)
                {
                    await ProcessJobAsync(
                        collectionId,
                        treName,
                        taskApiClientId,
                        taskApiClientSecret,
                        job,
                        stoppingToken);
                }
            }
            catch (OperationCanceledException)
                when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(
                    ex,
                    "Error polling or processing collection {CollectionId}",
                    collectionId);
            }

            try
            {
                await Task.Delay(
                    TimeSpan.FromSeconds(
                        Math.Max(1, _options.PollIntervalSeconds)),
                    stoppingToken);
            }
            catch (OperationCanceledException)
                when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }

        _logger.LogInformation(
            "Polling stopped for collection {CollectionId}",
            collectionId);
    }

    private async Task ProcessJobAsync(
        string collectionId,
        string treName,
        string taskApiClientId,
        string taskApiClientSecret,
        AvailabilityJob job,
        CancellationToken cancellationToken)
    {
        _logger.LogInformation(
            "Processing availability job {Uuid} for collection {CollectionId}",
            job.Uuid,
            collectionId);

        // Submit the availability task to TES API.
        var tesTaskId = await _tesSubmissionService.SubmitAvailabilityTaskAsync(job, _options.Project,
            treName, cancellationToken);

        _logger.LogInformation(
            "Availability job {Uuid} submitted to TES API as task {TaskId}",
            job.Uuid,
            tesTaskId);
        // Get the child submission ID
        var childSubmissionId = await _tesSubmissionService.GetChildSubmissionIdAsync(
            int.Parse(tesTaskId),
            treName,
            cancellationToken);

        // Wait for the submission to complete.
        using var submission = await _tesSubmissionService.WaitForCompletionAsync(
            childSubmissionId,
            cancellationToken);

        // Get the output bucket from the submission summary.
        var outputBucket = submission.RootElement
            .GetProperty("project")
            .GetProperty("outputBucket")
            .GetString();

        if (string.IsNullOrWhiteSpace(outputBucket))
        {
            throw new InvalidOperationException(
                $"No output bucket found for TES submission {childSubmissionId}.");
        }

        _logger.LogInformation(
            "Downloading results for TES submission {TaskId} from bucket {Bucket}",
            childSubmissionId,
            outputBucket);

        // Download output.json from S3 bucket.
        using var output = await _tesSubmissionService.DownloadResultsFromS3Async(
            childSubmissionId.ToString(),
            outputBucket,
            cancellationToken);

        // Extract the query result from output.json.
        if (!output.RootElement.TryGetProperty("queryResult", out var queryResult))
        {
            throw new InvalidOperationException(
                $"TES output for submission {childSubmissionId} does not contain queryResult.");
        }

        var result = JsonSerializer.Deserialize<QueryResult>(
                         queryResult.GetRawText(),
                         new JsonSerializerOptions(JsonSerializerDefaults.Web))
                     ?? throw new InvalidOperationException(
                         $"Could not deserialize queryResult for TES submission {childSubmissionId}.");

        // Create the JobResult
        var jobResult = new JobResult
        {
            Status = "ok",
            ProtocolVersion = job.ProtocolVersion,
            CollectionId = collectionId,
            Uuid = job.Uuid,
            Results = result
        };

        // Submit the result back to the Task API.
        await _client.SubmitResultAsync(
            job.Uuid,
            collectionId,
            taskApiClientId,
            taskApiClientSecret,
            jobResult,
            cancellationToken);

        _logger.LogInformation(
            "Successfully submitted result for availability job {Uuid} to collection {CollectionId}",
            job.Uuid,
            collectionId);
    }
}