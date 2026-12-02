using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using CofindBridge.Configuration;
using Hutch.Rackit.TaskApi.Models;
using Microsoft.Extensions.Options;

namespace CofindBridge.Services;

public sealed class CohortDiscoveryClient : ICohortDiscoveryClient
{
    private readonly HttpClient _httpClient;
    private readonly ILogger<CohortDiscoveryClient> _logger;

    public CohortDiscoveryClient(
        HttpClient httpClient,
        IOptions<BridgeOptions> options,
        ILogger<CohortDiscoveryClient> logger)
    {
        _httpClient = httpClient;
        _logger = logger;

        _httpClient.BaseAddress = new Uri(options.Value.CohortDiscoveryBaseUrl.TrimEnd('/') + "/");
    }

    private static HttpRequestMessage CreateRequest(
        HttpMethod method,
        string path,
        string taskApiClientId,
        string taskApiClientSecret)
    {
        var basicAuthCredentials = Convert.ToBase64String(
            Encoding.UTF8.GetBytes($"{taskApiClientId}:{taskApiClientSecret}"));

        var request = new HttpRequestMessage(method, path);
        request.Headers.Authorization = new AuthenticationHeaderValue("Basic", basicAuthCredentials);

        return request;
    }


    public async Task<AvailabilityJob?> FetchPendingTaskAsync(
        string collectionId,
        string taskApiClientId,
        string taskApiClientSecret,
        CancellationToken cancellationToken)
    {
        var path =
            $"task/nextjob/{Uri.EscapeDataString(collectionId)}";

        _logger.LogInformation(
            "Polling for availability jobs. Collection: {CollectionId}",
            collectionId);

        using var request = CreateRequest(HttpMethod.Get, path, taskApiClientId, taskApiClientSecret);

        using var response = await _httpClient.SendAsync(
            request,
            cancellationToken);

        if (response.StatusCode == HttpStatusCode.NoContent)
        {
            _logger.LogInformation(
                "Task API returned no pending jobs for collection {CollectionId}",
                collectionId);

            return null;
        }

        _logger.LogInformation(
            "Task API returned HTTP {StatusCode} for collection {CollectionId}",
            (int)response.StatusCode,
            collectionId);

        response.EnsureSuccessStatusCode();

        var responseBody = await response.Content.ReadAsStringAsync(
            cancellationToken);

        if (string.IsNullOrWhiteSpace(responseBody))
        {
            _logger.LogWarning(
                "Task API returned an empty response for collection {CollectionId}",
                collectionId);

            return null;
        }

        _logger.LogDebug(
            "Received job payload from collection {CollectionId}: {Payload}",
            collectionId,
            responseBody);

        var job = JsonSerializer.Deserialize<AvailabilityJob>(
            responseBody,
            new JsonSerializerOptions
            {
                PropertyNameCaseInsensitive = true
            });

        if (job is null)
        {
            _logger.LogWarning(
                "Could not deserialize availability job for collection {CollectionId}",
                collectionId);

            return null;
        }

        _logger.LogInformation(
            "Successfully received job {TaskId} from collection {CollectionId}",
            job.Uuid,
            collectionId);

        return job;
    }


    public async Task SubmitResultAsync(
        string taskId,
        string collectionId,
        string taskApiClientId,
        string taskApiClientSecret,
        JobResult result,
        CancellationToken cancellationToken)
    {
        var path =
            $"task/result/{Uri.EscapeDataString(taskId)}/" +
            $"{Uri.EscapeDataString(collectionId)}";

        using var request = CreateRequest(HttpMethod.Post, path, taskApiClientId, taskApiClientSecret);

        request.Content = new StringContent(
            JsonSerializer.Serialize(result),
            Encoding.UTF8,
            "application/json");

        using var response = await _httpClient.SendAsync(
            request,
            cancellationToken);

        response.EnsureSuccessStatusCode();

        _logger.LogInformation(
            "Result submitted for task {TaskId}, collection {CollectionId}",
            taskId,
            collectionId);
    }
}
