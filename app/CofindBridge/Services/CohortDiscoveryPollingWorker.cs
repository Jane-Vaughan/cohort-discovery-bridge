using CofindBridge.Configuration;
using CofindBridge.Models;
using CofindBridge.Repositories.DbContexts;
using Hutch.Rackit.TaskApi.Models;
using Microsoft.Extensions.Options;

namespace CofindBridge.Services;

public sealed class CohortDiscoveryPollingWorker : BackgroundService
{
    private readonly ICohortDiscoveryClient _client;
    private readonly BridgeOptions _options;
    private readonly TesOptions _tesOptions;
    private readonly ILogger<CohortDiscoveryPollingWorker> _logger;
    private readonly ITesSubmissionService _tesSubmissionService;
    private readonly IServiceScopeFactory _scopeFactory;

    public CohortDiscoveryPollingWorker(
        ICohortDiscoveryClient client,
        IOptions<BridgeOptions> options,
        IOptions<TesOptions> tesOptions,
        ILogger<CohortDiscoveryPollingWorker> logger,
        ITesSubmissionService tesSubmissionService,
        IServiceScopeFactory scopeFactory)
    {
        _client = client;
        _options = options.Value;
        _tesOptions = tesOptions.Value;
        _logger = logger;
        _tesSubmissionService = tesSubmissionService;
        _scopeFactory = scopeFactory;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        if (_options.Collections.Count == 0)
        {
            throw new InvalidOperationException(
                "At least one collection must be configured.");
        }

        _logger.LogInformation(
            "Cohort Discovery Bridge started with {CollectionCount} collections",
            _options.Collections.Count);

        var pollingTasks = _options.Collections.Select(
            collection => PollCollectionAsync(
                collection.CollectionId,
                stoppingToken));

        await Task.WhenAll(pollingTasks);
    }

    private async Task PollCollectionAsync(
        string collectionId,
        CancellationToken stoppingToken)
    {
        _logger.LogInformation(
            "Polling for Collection: {CollectionId}",
            collectionId);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var job = await _client.FetchPendingTaskAsync(
                    collectionId,
                    stoppingToken);

                if (job is not null)
                {
                    await ProcessJobAsync(
                        collectionId,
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
        AvailabilityJob job,
        CancellationToken cancellationToken)
    {
        _logger.LogInformation(
            "Processing availability job {Uuid} for collection {CollectionId}",
            job.Uuid,
            collectionId);

        var treName = GetCollection(collectionId).TreName;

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

        // Persist the in-flight submission so a restart can resume polling it;
        // the scheduled TesSubmissionPollingJob takes it from here.
        var now = DateTime.UtcNow;

        using (var scope = _scopeFactory.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ApplicationDbContext>();

            db.JobSubmissions.Add(new JobSubmission
            {
                JobUuid = job.Uuid,
                CollectionId = collectionId,
                ProtocolVersion = job.ProtocolVersion,
                TesTaskId = tesTaskId,
                TesSubmissionId = childSubmissionId,
                Status = JobSubmissionStatus.Submitted,
                SubmittedAt = now,
                ExpiresAt = now.AddMinutes(_tesOptions.SubmissionExpiryMinutes)
            });

            await db.SaveChangesAsync(cancellationToken);
        }

        _logger.LogInformation(
            "Persisted in-flight TES submission {ChildSubmissionId} for availability job {Uuid}; " +
            "polling will resume via the scheduled Hangfire job.",
            childSubmissionId,
            job.Uuid);
    }

    private BridgeCollectionOptions GetCollection(string collectionId)
    {
        return _options.Collections.FirstOrDefault(c => string.Equals(c.CollectionId,collectionId,StringComparison.OrdinalIgnoreCase))
               ?? throw new InvalidOperationException($"No configuration found for collection {collectionId}.");
    }
}