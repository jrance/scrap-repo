public enum RunStatus
{
    Queued,
    Running,
    Completed,
    Failed
}

public sealed record ExecuteRequest(string? Input);

public sealed record ExecuteStartResponse(string ThreadId, string RunId);

public sealed record WorkItem(
    string ThreadId,
    string RunId,
    DateTimeOffset EnqueuedAt,
    ExecuteRequest Request
);

public sealed record RunInfo(
    string ThreadId,
    string RunId,
    RunStatus Status,
    DateTimeOffset CreatedAt,
    DateTimeOffset? StartedAt = null,
    DateTimeOffset? CompletedAt = null,
    string? Error = null
);
