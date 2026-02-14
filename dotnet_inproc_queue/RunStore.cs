using System.Collections.Concurrent;

public interface IRunStore
{
    void Create(RunInfo run);
    bool TryGet(string runId, out RunInfo run);
    void Update(string runId, Func<RunInfo, RunInfo> update);
}

public sealed class InMemoryRunStore : IRunStore
{
    private readonly ConcurrentDictionary<string, RunInfo> _runs = new();

    public void Create(RunInfo run)
    {
        if (!_runs.TryAdd(run.RunId, run))
            throw new InvalidOperationException($"RunId already exists: {run.RunId}");
    }

    public bool TryGet(string runId, out RunInfo run) => _runs.TryGetValue(runId, out run!);

    public void Update(string runId, Func<RunInfo, RunInfo> update)
    {
        _runs.AddOrUpdate(
            runId,
            addValueFactory: _ => throw new KeyNotFoundException($"Run not found: {runId}"),
            updateValueFactory: (_, existing) => update(existing)
        );
    }
}
