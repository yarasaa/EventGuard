using System.Data.Common;
using System.Diagnostics;
using EventGuard.Runtime;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace EventGuard.Hosting;

internal sealed class JsonConsumer<TMessage, TSession, THandler>(IServiceProvider services, string name,
    ITransactionalWorkStore<TSession> store, JsonConsumerOptions<TMessage> options) : IEventGuardConsumer<TMessage>
    where TMessage : notnull where THandler : class, IEventGuardHandler<TMessage, TSession>
{
    // One stable category lets operators raise detail for every consumer without naming generic types.
    internal const string LogCategory = "EventGuard.Hosting.Consumer";
    private readonly ILogger _logger = services.GetService<ILoggerFactory>()?.CreateLogger(LogCategory) ?? NullLogger.Instance;
    // Timer callbacks can run up to one system clock tick (about 16 ms on Windows) before Stopwatch reaches the due time.
    private static readonly TimeSpan TimerSlack = TimeSpan.FromMilliseconds(50);

    public WorkSubmission Map(ReadOnlyMemory<byte> originalJson) =>
        options.Contract.Map(options.Scope, options.Policy, originalJson, options.Identity);

    public Task<AcceptanceResult> SubmitAsync(TMessage message, CancellationToken cancellationToken = default) =>
        SubmitJsonAsync(options.Contract.Encode(message), cancellationToken);

    public Task<AcceptanceResult> SubmitJsonAsync(ReadOnlyMemory<byte> originalJson, CancellationToken cancellationToken = default) =>
        store.AcceptAsync(Map(originalJson), cancellationToken);

    public Task<WorkItem?> FindAsync(Guid workId, CancellationToken cancellationToken = default) =>
        store.FindAsync(options.Scope, workId, cancellationToken);

    internal async Task ValidateAsync(CancellationToken ct)
    {
        if (store is not IStoreStartupCheck check)
            throw new NotSupportedException("Hosted consumers require IStoreStartupCheck. Use WorkPump directly for custom unchecked stores.");
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(options.Worker.StartupTimeout);
        var report = await check.ValidateStartupAsync(new(options.Scope.Tenant, StoreRole.Consumer, options.Worker.Startup), timeout.Token);
        timeout.Token.ThrowIfCancellationRequested();
        var required = options.Worker.Startup.RequiredCapabilities | StoreCapabilities.ConsumerTransactions;
        if ((report.Capabilities & required) != required || options.Worker.Startup.RequireTenantBudget && !report.TenantBudgetConfigured)
            throw new NotSupportedException("Store capabilities or tenant budget do not satisfy this consumer's startup requirements.");
        await using var scope = services.CreateAsyncScope();
        _ = scope.ServiceProvider.GetRequiredService<THandler>();
    }

    // Startup validation stays fail-fast. After startup, claim/settlement faults (connection loss, failover,
    // deadlock victims) are logged and retried after FaultDelay. A persistent fault (dropped table, revoked
    // permission) still stops the host after MaximumConsecutiveFaults, so the orchestrator restarts the process.
    internal Task RunAsync(CancellationToken ct) => new WorkPump<TSession>(store, options.Scope, HandleAsync,
        options.Retry, HostedWorkerOptions.WithFaultLimit(options.Worker), OnFault, services.GetService<RuntimeTelemetry>()).RunAsync(ct);

    private async ValueTask HandleAsync(WorkItem work, ReadOnlyMemory<byte> payload, TSession session, CancellationToken ct)
    {
        var started = Stopwatch.GetTimestamp();
        try
        {
            var message = options.Contract.Decode(payload);
            await using var scope = services.CreateAsyncScope();
            await scope.ServiceProvider.GetRequiredService<THandler>().HandleAsync(message, work, session, ct);
        }
        // The filter logs at the throw site and never catches: the store still classifies and records the failure.
        catch (Exception error) when (LogHandlerFailure(work, error, started, ct)) { throw; }
    }

    private bool LogHandlerFailure(WorkItem work, Exception error, long started, CancellationToken ct)
    {
        try
        {
            if (error is OperationCanceledException && ct.IsCancellationRequested)
            {
                // Mirrors WorkPump: only an elapsed deadline outside shutdown becomes a recorded TimeoutException.
                var stopping = services.GetService<IHostApplicationLifetime>()?.ApplicationStopping.IsCancellationRequested == true;
                if (!stopping && options.Worker.HandlerTimeout is { } limit && Stopwatch.GetElapsedTime(started) + TimerSlack >= limit)
                    _logger.LogWarning("EventGuard consumer {Worker} handler exceeded its HandlerTimeout {HandlerTimeout} for work {WorkId} attempt {Attempt}; a transient failure is recorded within the attempt budget.",
                        name, limit, work.Id, work.AttemptCount);
                else
                    _logger.LogDebug("EventGuard consumer {Worker} cancelled work {WorkId} attempt {Attempt} because its worker is stopping; the work remains durable.",
                        name, work.Id, work.AttemptCount);
                return false;
            }
            _logger.LogWarning("EventGuard consumer {Worker} handler failed for work {WorkId} attempt {Attempt} ({ErrorType}{SqlState}).",
                name, work.Id, work.AttemptCount, error.GetType().FullName, SqlState(error));
            LogDetails(error, work.Id);
        }
        catch { /* Logging must never change how the store records this attempt. */ }
        return false;
    }

    private void OnFault(Exception error)
    {
        _logger.LogWarning("EventGuard consumer {Worker} could not claim or settle work ({ErrorType}{SqlState}); retrying after {FaultDelay}.",
            name, error.GetType().FullName, SqlState(error), options.Worker.FaultDelay);
        LogDetails(error, null);
    }

    // Provider and handler messages can contain SQL, payload fields or connection details.
    // Types and SQLSTATE codes are always safe to log; messages and stacks appear only when Debug is enabled.
    private void LogDetails(Exception error, Guid? workId)
    {
        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.LogDebug(error, "EventGuard consumer {Worker} failure details for work {WorkId}.", name, workId);
    }

    private static string SqlState(Exception error)
    {
        for (var current = error; current is not null; current = current.InnerException)
            if (current is DbException { SqlState: { Length: > 0 } state }) return ", SQLSTATE " + state;
        return "";
    }
}
