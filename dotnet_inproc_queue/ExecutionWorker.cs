using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Threading.Channels;

public sealed class ExecutionWorker : BackgroundService
{
    private readonly IWorkQueue _queue;
    private readonly IRunStore _runs;
    private readonly ILogger<ExecutionWorker> _logger;
    private readonly int _maxDegreeOfParallelism;

    public ExecutionWorker(
        IWorkQueue queue,
        IRunStore runs,
        ILogger<ExecutionWorker> logger,
        int maxDegreeOfParallelism = 4)
    {
        _queue = queue;
        _runs = runs;
        _logger = logger;
        _maxDegreeOfParallelism = Math.Max(1, maxDegreeOfParallelism);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var throttler = new SemaphoreSlim(_maxDegreeOfParallelism, _maxDegreeOfParallelism);
        var inFlight = new List<Task>();

        try
        {
            await foreach (var item in _queue.Reader.ReadAllAsync(stoppingToken))
            {
                await throttler.WaitAsync(stoppingToken);

                // Run each item without blocking the reader loop (while respecting throttling).
                var task = ProcessOneAsync(item, throttler, stoppingToken);
                inFlight.Add(task);

                // Keep the list from growing forever.
                inFlight.RemoveAll(t => t.IsCompleted);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // normal shutdown
        }
        finally
        {
            // Best effort: wait for any in-flight items to finish (optional).
            try { await Task.WhenAll(inFlight); } catch { /* ignore */ }
        }
    }

    private async Task ProcessOneAsync(WorkItem item, SemaphoreSlim throttler, CancellationToken ct)
    {
        try
        {
            _runs.Update(item.RunId, r => r with
            {
                Status = RunStatus.Running,
                StartedAt = DateTimeOffset.UtcNow
            });

            _logger.LogInformation("Starting run {RunId} (thread {ThreadId})", item.RunId, item.ThreadId);

            // TODO: replace with your real long-running work:
            await DoLongRunningWorkAsync(item, ct);

            _runs.Update(item.RunId, r => r with
            {
                Status = RunStatus.Completed,
                CompletedAt = DateTimeOffset.UtcNow
            });

            _logger.LogInformation("Completed run {RunId}", item.RunId);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // If host is shutting down mid-run you can mark as failed/canceled.
            _runs.Update(item.RunId, r => r with
            {
                Status = RunStatus.Failed,
                CompletedAt = DateTimeOffset.UtcNow,
                Error = "Canceled due to shutdown."
            });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Run {RunId} failed", item.RunId);

            _runs.Update(item.RunId, r => r with
            {
                Status = RunStatus.Failed,
                CompletedAt = DateTimeOffset.UtcNow,
                Error = ex.Message
            });
        }
        finally
        {
            throttler.Release();
        }
    }

    private static async Task DoLongRunningWorkAsync(WorkItem item, CancellationToken ct)
    {
        // Example placeholder:
        await Task.Delay(TimeSpan.FromSeconds(5), ct);
    }
}
