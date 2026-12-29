using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace EventGuard.Runtime;

/// <summary>Process-local loop progress. Values are not durable and do not describe a backlog.</summary>
/// <param name="RunningLoops">Pump loops currently running with this telemetry instance.</param>
/// <param name="ActiveCycles">Claim/execute or publish cycles currently in progress.</param>
/// <param name="LastCycleCompleted">When any cycle last finished, including idle and faulted cycles.</param>
/// <param name="OldestActiveCycle">How long the oldest in-progress cycle has been running; null when none is active.</param>
public sealed record RuntimeLoopSnapshot(int RunningLoops, int ActiveCycles, DateTimeOffset? LastCycleCompleted, TimeSpan? OldestActiveCycle);

public sealed partial class RuntimeTelemetry
{
    public const string ConsumerComponent = "consumer";
    public const string OutboxComponent = "outbox";

    private sealed class Activity
    {
        public long Loops, Active, LastCycle, Started;
        public long Completed, Published, Retried, DeadLetter, Unconfirmed;
        // Start timestamp -> number of cycles that began at that tick. Bounded by local concurrency.
        public readonly ConcurrentDictionary<long, int> Running = new();
    }
    private readonly Activity _consumer = new();
    private readonly Activity _outbox = new();
    private Activity For(string component) => component == "consumer" ? _consumer : _outbox;

    /// <summary>
    /// Reads process-local progress for liveness checks, aggregated over every pump that uses this instance.
    /// A cycle that stays active far beyond its handler and settlement timeouts indicates a stalled loop.
    /// </summary>
    public RuntimeLoopSnapshot GetLoopSnapshot(string component)
    {
        if (component is not (ConsumerComponent or OutboxComponent)) throw new ArgumentOutOfRangeException(nameof(component));
        var state = For(component);
        long? oldest = null;
        foreach (var started in state.Running.Keys)
            if (oldest is null || started < oldest) oldest = started;
        var last = Interlocked.Read(ref state.LastCycle);
        return new((int)Interlocked.Read(ref state.Loops), (int)Interlocked.Read(ref state.Active),
            last == 0 ? null : DateTimeOffset.FromUnixTimeMilliseconds(last),
            oldest is { } timestamp ? Stopwatch.GetElapsedTime(timestamp) : null);
    }

    private static void Track(Activity state, long started) => state.Running.AddOrUpdate(started, 1, static (_, count) => count + 1);
    private static void Release(Activity state, long started)
    {
        while (state.Running.TryGetValue(started, out var count))
        {
            var released = count <= 1
                ? state.Running.TryRemove(new KeyValuePair<long, int>(started, count))
                : state.Running.TryUpdate(started, count - 1, count);
            if (released) return;
        }
    }

    private void AddWorkerInstruments()
    {
        Gauge("eventguard_worker_running_loops", a => Interlocked.Read(ref a.Loops));
        Gauge("eventguard_worker_active_cycles", a => Interlocked.Read(ref a.Active));
        Gauge("eventguard_worker_last_cycle_timestamp_seconds", a => Interlocked.Read(ref a.LastCycle) / 1000d);
        Gauge("eventguard_worker_started_timestamp_seconds", a => Interlocked.Read(ref a.Started) / 1000d);
        Gauge("eventguard_worker_observed_timestamp_seconds", _ => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() / 1000d);
    }
    private void Gauge(string name, Func<Activity, double> value) => _meter.CreateObservableGauge(name,
        () => new[] { new Measurement<double>(value(_consumer), new KeyValuePair<string, object?>("component", "consumer")),
            new Measurement<double>(value(_outbox), new KeyValuePair<string, object?>("component", "outbox")) });

    internal void StartLoop(string component)
    {
        var state = For(component);
        Interlocked.CompareExchange(ref state.Started, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 0);
        Interlocked.Increment(ref state.Loops);
    }
    internal void StopLoop(string component) => Interlocked.Decrement(ref For(component).Loops);
}
