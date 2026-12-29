using EventGuard.Runtime;

namespace EventGuard.Hosting;

/// <summary>Safe to expose from a probe: worker names, error types and durations, never payloads or provider messages.</summary>
public sealed record EventGuardHealthReport(bool IsHealthy, string Description);

/// <summary>
/// Process-local liveness for container probes. Unhealthy means restarting this process can help: a supervised
/// worker stopped, or a consumer/outbox cycle has stayed active longer than <c>stallAfter</c>. Store outages that
/// fail fast and are retried keep the process healthy. Durable backlog and queue age belong to the dashboard.
/// </summary>
public sealed class EventGuardHealth(EventGuardHostStatus status, RuntimeTelemetry telemetry)
{
    /// <param name="stallAfter">Longer than HandlerTimeout plus SettlementTimeout and the slowest expected claim.</param>
    public EventGuardHealthReport Check(TimeSpan stallAfter)
    {
        if (stallAfter <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(stallAfter));
        if (status.Failure is { } failure)
            return new(false, $"EventGuard worker '{failure.WorkerName}' stopped ({failure.ErrorType}).");
        foreach (var component in new[] { RuntimeTelemetry.ConsumerComponent, RuntimeTelemetry.OutboxComponent })
        {
            var loop = telemetry.GetLoopSnapshot(component);
            if (loop.RunningLoops > 0 && loop.OldestActiveCycle is { } age && age > stallAfter)
                return new(false, $"An EventGuard {component} cycle has been active for {age:c}.");
        }
        return new(true, "EventGuard workers are running.");
    }
}
