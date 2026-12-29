namespace EventGuard.Runtime;

// Host-agnostic: await RunAsync(stoppingToken) from a Worker Service, console, or BackgroundService.
// This is bounded local concurrency, not a distributed rate limiter.
public sealed class WorkPump<TSession>
{
    private readonly ITransactionalWorkStore<TSession> _store;
    private readonly WorkScope _scope;
    private readonly Func<WorkItem, ReadOnlyMemory<byte>, TSession, CancellationToken, ValueTask> _handler;
    private readonly Func<WorkItem, ReadOnlyMemory<byte>, TSession, CancellationToken, ValueTask> _execute;
    private readonly RetryPolicy _retry;
    private readonly WorkPumpOptions _options;
    private readonly Action<Exception>? _onFault;
    private readonly RuntimeTelemetry? _telemetry;

    public WorkPump(ITransactionalWorkStore<TSession> store, WorkScope scope,
        Func<WorkItem, ReadOnlyMemory<byte>, TSession, CancellationToken, ValueTask> handler,
        RetryPolicy? retry = null, WorkPumpOptions? options = null, Action<Exception>? onFault = null, RuntimeTelemetry? telemetry = null)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _scope = scope ?? throw new ArgumentNullException(nameof(scope));
        _handler = handler ?? throw new ArgumentNullException(nameof(handler));
        _retry = retry ?? new();
        _options = options ?? new();
        _onFault = onFault;
        _telemetry = telemetry;
        _execute = _options.HandlerTimeout is { } timeout
            ? (work, payload, session, ct) => HandleWithDeadlineAsync(work, payload, session, timeout, ct)
            : _handler;
    }

    public async Task RunAsync(CancellationToken stoppingToken)
    {
        await StoreStartup.ValidateAsync(_store, _scope.Tenant, StoreRole.Consumer, _options.Startup, stoppingToken, _options.StartupTimeout);
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var workers = Enumerable.Range(0, _options.MaximumConcurrency).Select(_ => SuperviseAsync()).ToArray();
        await Task.WhenAll(workers);

        async Task SuperviseAsync()
        {
            _telemetry?.StartLoop("consumer");
            try { await RunWorkerAsync(shutdown.Token); }
            catch (OperationCanceledException) when (shutdown.IsCancellationRequested) { }
            catch
            {
                // A fault must not leave sibling loops running after the caller observes failure.
                shutdown.Cancel();
                throw;
            }
            finally { _telemetry?.StopLoop("consumer"); }
        }
    }

    private async Task RunWorkerAsync(CancellationToken ct)
    {
        var consecutiveFaults = 0;
        while (!ct.IsCancellationRequested)
        {
            WorkClaim? claim;
            try
            {
                var started = _telemetry?.Begin("consumer") ?? 0;
                var outcome = "unconfirmed";
                try
                {
                    claim = await _store.ClaimNextAsync(_scope, Guid.NewGuid(), _options.LeaseDuration, ct);
                    outcome = claim is null ? "idle" : RuntimeTelemetry.WorkOutcome((await _store.ExecuteAsync(claim, _execute, _retry, ct)).Status);
                }
                finally { _telemetry?.End("consumer", outcome, started); }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
            catch (Exception error) when (_onFault is not null)
            {
                // Failed claims/executions remain durable; recovery still follows store locking rules.
                _onFault(error);
                // A persistent fault (revoked permission, dropped schema) must eventually surface to the host.
                if (_options.MaximumConsecutiveFaults is { } limit && ++consecutiveFaults >= limit) throw;
                await Task.Delay(_options.FaultDelay, ct);
                continue;
            }
            consecutiveFaults = 0;
            if (claim is null) await Task.Delay(_options.IdleDelay, ct);
        }
    }

    private async ValueTask HandleWithDeadlineAsync(WorkItem work, ReadOnlyMemory<byte> payload, TSession session,
        TimeSpan timeout, CancellationToken ct)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadline.CancelAfter(timeout);
        try { await _handler(work, payload, session, deadline.Token); }
        catch (OperationCanceledException error) when (deadline.IsCancellationRequested && !ct.IsCancellationRequested)
        {
            // An elapsed deadline is a transient work failure, not host shutdown: the store rolls back the
            // handler's writes and schedules a retry within the configured attempt budget.
            throw new TimeoutException($"The handler did not complete within its {timeout:c} HandlerTimeout.", error);
        }
    }
}
