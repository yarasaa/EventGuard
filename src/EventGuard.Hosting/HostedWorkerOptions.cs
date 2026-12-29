using EventGuard.Runtime;

namespace EventGuard.Hosting;

internal static class HostedWorkerOptions
{
    /// <summary>
    /// Hosted consumers retry store faults in process but must still surface a persistent fault to the host.
    /// About ten seconds with the default one-second FaultDelay.
    /// </summary>
    internal const int DefaultMaximumConsecutiveFaults = 10;

    // Keep in step with WorkPumpOptions; a reflection test fails when a new public property is not copied.
    internal static WorkPumpOptions WithFaultLimit(WorkPumpOptions worker) =>
        worker.MaximumConsecutiveFaults is not null ? worker
        : new(worker.Startup, worker.MaximumConcurrency, worker.LeaseDuration, worker.IdleDelay, worker.FaultDelay)
        {
            StartupTimeout = worker.StartupTimeout,
            SettlementTimeout = worker.SettlementTimeout,
            ExternalCallTimeout = worker.ExternalCallTimeout,
            ExternalPermitRetention = worker.ExternalPermitRetention,
            ExternalPermitCleanupInterval = worker.ExternalPermitCleanupInterval,
            HandlerTimeout = worker.HandlerTimeout,
            MaximumConsecutiveFaults = DefaultMaximumConsecutiveFaults
        };
}
