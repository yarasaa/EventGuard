using System.Collections.Concurrent;
using System.Threading.Channels;
using EventGuard.Runtime;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace EventGuard.Hosting.Tests;

public sealed class ResilienceTests
{
    private static readonly WorkScope Scope = new("test", "resilience", "source", "message");
    private const string Secret = "Password=do-not-log";

    private static JsonConsumerOptions<Message> Options(WorkPumpOptions worker) => new(Scope,
        new("message-id/v1", "raw-json/v1"), new("message", 1, m => m.Version, _ => { }),
        m => (m.Id.ToString("D"), m.Id), worker);

    private static WorkPumpOptions Worker(int? faultLimit = null, TimeSpan? handlerTimeout = null) =>
        new(maximumConcurrency: 1, idleDelay: TimeSpan.FromMilliseconds(5), faultDelay: TimeSpan.FromMilliseconds(5))
        { MaximumConsecutiveFaults = faultLimit, HandlerTimeout = handlerTimeout };

    private static (HostApplicationBuilder Builder, LogSink Logs) Builder()
    {
        var builder = Host.CreateApplicationBuilder();
        var logs = new LogSink();
        builder.Logging.ClearProviders();
        builder.Logging.SetMinimumLevel(LogLevel.Debug);
        builder.Logging.AddProvider(logs);
        builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(3));
        return (builder, logs);
    }

    [Fact]
    public async Task Hosted_consumer_logs_store_faults_without_secrets_and_keeps_processing()
    {
        var (builder, logs) = Builder();
        var store = new ScriptedStore { FailedClaims = 3 };
        builder.Services.AddEventGuard().AddJsonConsumer<Message, Session, NoopHandler>("messages", Options(Worker()), _ => store);
        using var host = builder.Build();
        var accepted = await host.Services.GetRequiredKeyedService<IEventGuardConsumer<Message>>("messages").SubmitAsync(new(Guid.NewGuid(), 1));
        await host.StartAsync();
        await UntilAsync(() => store.Items[accepted.Work.Id].State == WorkState.Completed);
        var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        Assert.False(lifetime.ApplicationStopping.IsCancellationRequested);
        Assert.Null(host.Services.GetRequiredService<EventGuardHostStatus>().Failure);
        await host.StopAsync();

        var faults = logs.Consumer(LogLevel.Warning).Where(e => e.Message.Contains("could not claim or settle")).ToArray();
        Assert.Equal(3, faults.Length);
        Assert.All(faults, e => Assert.Contains("System.IO.IOException", e.Message));
        Assert.All(logs.Entries.Where(e => e.Level >= LogLevel.Information), e => Assert.DoesNotContain(Secret, e.Message + e.Error));
        // Details remain available to operators who explicitly enable Debug for the consumer category.
        Assert.Equal(3, logs.Consumer(LogLevel.Debug).Count(e => e.Error is IOException));
    }

    [Fact]
    public async Task Consecutive_fault_limit_stops_the_host_and_reports_unhealthy()
    {
        var (builder, _) = Builder();
        var store = new ScriptedStore { FailedClaims = int.MaxValue };
        builder.Services.AddEventGuard().AddJsonConsumer<Message, Session, NoopHandler>("messages", Options(Worker(faultLimit: 3)), _ => store);
        using var host = builder.Build();
        var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        var stopping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = lifetime.ApplicationStopping.Register(() => stopping.TrySetResult());
        await host.StartAsync();
        await stopping.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(3, store.Claims);
        Assert.Equal("messages", host.Services.GetRequiredService<EventGuardHostStatus>().Failure!.WorkerName);
        var health = host.Services.GetRequiredService<EventGuardHealth>().Check(TimeSpan.FromMinutes(1));
        Assert.False(health.IsHealthy);
        Assert.Contains("messages", health.Description);
        await host.StopAsync();
    }

    [Fact]
    public async Task Hosted_consumer_stops_after_the_default_fault_limit_when_a_fault_persists()
    {
        var (builder, _) = Builder();
        var store = new ScriptedStore { FailedClaims = int.MaxValue };
        builder.Services.AddEventGuard().AddJsonConsumer<Message, Session, NoopHandler>("messages", Options(Worker()), _ => store);
        using var host = builder.Build();
        var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        var stopping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = lifetime.ApplicationStopping.Register(() => stopping.TrySetResult());
        await host.StartAsync();
        await stopping.Task.WaitAsync(TimeSpan.FromSeconds(5));
        // A missing table or revoked permission must still restart the process, as the onboarding check requires.
        Assert.Equal(HostedWorkerOptions.DefaultMaximumConsecutiveFaults, store.Claims);
        Assert.Equal("messages", host.Services.GetRequiredService<EventGuardHostStatus>().Failure!.WorkerName);
        await host.StopAsync();
    }

    [Fact]
    public void Hosted_fault_limit_copy_preserves_every_other_worker_setting()
    {
        var original = new WorkPumpOptions(new StoreStartupOptions(StoreCapabilities.ConsumerTransactions, true), 7,
            TimeSpan.FromSeconds(41), TimeSpan.FromMilliseconds(70), TimeSpan.FromSeconds(3))
        {
            StartupTimeout = TimeSpan.FromSeconds(6), SettlementTimeout = TimeSpan.FromSeconds(11),
            ExternalCallTimeout = TimeSpan.FromSeconds(21), ExternalPermitRetention = TimeSpan.FromHours(2),
            ExternalPermitCleanupInterval = TimeSpan.FromMinutes(6), HandlerTimeout = TimeSpan.FromSeconds(9)
        };
        var hosted = HostedWorkerOptions.WithFaultLimit(original);
        Assert.Equal(HostedWorkerOptions.DefaultMaximumConsecutiveFaults, hosted.MaximumConsecutiveFaults);
        foreach (var property in typeof(WorkPumpOptions).GetProperties().Where(p => p.Name != nameof(WorkPumpOptions.MaximumConsecutiveFaults)))
            Assert.Equal(property.GetValue(original), property.GetValue(hosted));
        var configured = new WorkPumpOptions { MaximumConsecutiveFaults = 2 };
        Assert.Same(configured, HostedWorkerOptions.WithFaultLimit(configured));
    }

    [Fact]
    public async Task Handler_timeout_is_a_transient_failure_and_is_logged()
    {
        var (builder, logs) = Builder();
        var store = new ScriptedStore();
        builder.Services.AddEventGuard().AddJsonConsumer<Message, Session, WaitingHandler>("messages",
            Options(Worker(handlerTimeout: TimeSpan.FromMilliseconds(50))), _ => store);
        using var host = builder.Build();
        var accepted = await host.Services.GetRequiredKeyedService<IEventGuardConsumer<Message>>("messages").SubmitAsync(new(Guid.NewGuid(), 1));
        await host.StartAsync();
        await UntilAsync(() => store.Items[accepted.Work.Id].State == WorkState.RetryScheduled);
        await host.StopAsync();

        var (error, kind) = Assert.Single(store.Failures);
        var timeout = Assert.IsType<TimeoutException>(error);
        Assert.IsAssignableFrom<OperationCanceledException>(timeout.InnerException);
        Assert.Equal(FailureKind.Transient, kind);
        Assert.Contains(logs.Consumer(LogLevel.Warning), e => e.Message.Contains("exceeded its HandlerTimeout") && e.Message.Contains(accepted.Work.Id.ToString()));
        Assert.Null(host.Services.GetRequiredService<EventGuardHostStatus>().Failure);
    }

    [Fact]
    public async Task Shutdown_is_not_reported_as_a_handler_timeout()
    {
        var (builder, logs) = Builder();
        var store = new ScriptedStore();
        builder.Services.AddEventGuard().AddJsonConsumer<Message, Session, WaitingHandler>("messages",
            Options(Worker(handlerTimeout: TimeSpan.FromHours(1))), _ => store);
        using var host = builder.Build();
        await host.Services.GetRequiredKeyedService<IEventGuardConsumer<Message>>("messages").SubmitAsync(new(Guid.NewGuid(), 1));
        await host.StartAsync();
        await UntilAsync(() => store.Executions == 1);
        await host.StopAsync();

        var (error, kind) = Assert.Single(store.Failures);
        Assert.IsAssignableFrom<OperationCanceledException>(error);
        Assert.Equal(FailureKind.Cancelled, kind);
        Assert.DoesNotContain(logs.Consumer(LogLevel.Warning), e => e.Message.Contains("exceeded its HandlerTimeout"));
        Assert.Contains(logs.Consumer(LogLevel.Debug), e => e.Message.Contains("worker is stopping"));
    }

    [Fact]
    public async Task Health_reports_a_cycle_that_outlives_the_stall_threshold()
    {
        var (builder, _) = Builder();
        var store = new ScriptedStore();
        var gate = new Gate();
        builder.Services.AddSingleton(gate);
        builder.Services.AddEventGuard().AddJsonConsumer<Message, Session, BlockingHandler>("messages", Options(Worker()), _ => store);
        using var host = builder.Build();
        var health = host.Services.GetRequiredService<EventGuardHealth>();
        await host.StartAsync();
        await Task.Delay(50);
        Assert.True(health.Check(TimeSpan.FromMilliseconds(500)).IsHealthy);

        var accepted = await host.Services.GetRequiredKeyedService<IEventGuardConsumer<Message>>("messages").SubmitAsync(new(Guid.NewGuid(), 1));
        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(200);
        var stalled = health.Check(TimeSpan.FromMilliseconds(100));
        Assert.False(stalled.IsHealthy);
        Assert.Contains("consumer cycle", stalled.Description);

        gate.Release.SetResult();
        await UntilAsync(() => store.Items[accepted.Work.Id].State == WorkState.Completed);
        await UntilAsync(() => health.Check(TimeSpan.FromMilliseconds(100)).IsHealthy);
        await host.StopAsync();
    }

    [Fact]
    public void Handler_timeout_and_fault_limit_are_configurable_and_can_be_cleared_per_worker()
    {
        var settings = new EventGuardConfiguration(ConfigurationTests.Json("""
            {"EventGuard":{"Defaults":{"Worker":{"HandlerTimeout":"00:00:20","MaximumConsecutiveFaults":60}},
              "Workers":{"fast":{"Worker":{"HandlerTimeout":"00:00:02"}},
                "legacy":{"Worker":{"HandlerTimeout":"disabled","MaximumConsecutiveFaults":1000000}}}}}
            """).GetSection("EventGuard"));
        var fast = settings.GetWorkerOptions("fast");
        Assert.Equal(TimeSpan.FromSeconds(2), fast.HandlerTimeout);
        Assert.Equal(60, fast.MaximumConsecutiveFaults);
        var legacy = settings.GetWorkerOptions("legacy");
        Assert.Null(legacy.HandlerTimeout);
        Assert.Equal(1_000_000, legacy.MaximumConsecutiveFaults);
        Assert.Equal(TimeSpan.FromSeconds(20), settings.GetWorkerOptions("other").HandlerTimeout);
        Assert.Null(new EventGuardConfiguration(ConfigurationTests.Json("{}").GetSection("EventGuard")).GetWorkerOptions("other").HandlerTimeout);
    }

    [Theory]
    [InlineData("HandlerTimeout", "\"00:00:00\"")]
    [InlineData("HandlerTimeout", "\"soon\"")]
    [InlineData("MaximumConsecutiveFaults", "0")]
    [InlineData("MaximumConsecutiveFaults", "\"never\"")]
    [InlineData("MaximumConsecutiveFaults", "\"unlimited\"")]
    public void Invalid_handler_timeout_or_fault_limit_names_the_setting(string key, string value)
    {
        var json = "{\"EventGuard\":{\"Workers\":{\"messages\":{\"Worker\":{\"" + key + "\":" + value + "}}}}}";
        var error = Assert.Throws<EventGuardConfigurationException>(() =>
            new EventGuardConfiguration(ConfigurationTests.Json(json).GetSection("EventGuard")).GetWorkerOptions("messages"));
        Assert.EndsWith(":" + key, error.ConfigurationPath);
    }

    [Fact]
    public void Pump_options_reject_unsupported_fault_limits_and_timeouts()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new WorkPumpOptions { MaximumConsecutiveFaults = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(() => new WorkPumpOptions { HandlerTimeout = TimeSpan.Zero });
        Assert.Null(new WorkPumpOptions().HandlerTimeout);
        Assert.Null(new WorkPumpOptions().MaximumConsecutiveFaults);
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!condition()) await Task.Delay(5, timeout.Token);
    }

    public sealed record Message(Guid Id, int Version);
    public sealed class Session;
    public sealed class Gate
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
    public sealed class NoopHandler : IEventGuardHandler<Message, Session>
    {
        public ValueTask HandleAsync(Message message, WorkItem work, Session session, CancellationToken ct) => ValueTask.CompletedTask;
    }
    public sealed class WaitingHandler : IEventGuardHandler<Message, Session>
    {
        public async ValueTask HandleAsync(Message message, WorkItem work, Session session, CancellationToken ct) =>
            await Task.Delay(Timeout.Infinite, ct);
    }
    // Ignores its token on purpose: only a liveness probe can detect this kind of stall.
    public sealed class BlockingHandler(Gate gate) : IEventGuardHandler<Message, Session>
    {
        public async ValueTask HandleAsync(Message message, WorkItem work, Session session, CancellationToken ct)
        {
            gate.Entered.TrySetResult();
            await gate.Release.Task;
        }
    }

    private sealed class LogSink : ILoggerProvider
    {
        public ConcurrentQueue<(string Category, LogLevel Level, string Message, Exception? Error)> Entries { get; } = new();
        public IEnumerable<(string Category, LogLevel Level, string Message, Exception? Error)> Consumer(LogLevel level) =>
            Entries.Where(e => e.Category == "EventGuard.Hosting.Consumer" && e.Level == level);
        public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);
        public void Dispose() { }
        private sealed class Logger(LogSink sink, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                sink.Entries.Enqueue((category, logLevel, formatter(state, exception), exception));
        }
    }

    // Host behavior double: records how the store would classify handler failures instead of persisting them.
    private sealed class ScriptedStore : ITransactionalWorkStore<Session>, IStoreStartupCheck
    {
        private readonly Channel<WorkClaim> _pending = Channel.CreateUnbounded<WorkClaim>();
        public ConcurrentDictionary<Guid, WorkItem> Items { get; } = new();
        public ConcurrentQueue<(Exception Error, FailureKind Kind)> Failures { get; } = new();
        public int FailedClaims { get; init; }
        public int Claims;
        public int Executions;
        public Task<StoreStartupReport> ValidateStartupAsync(StoreStartupRequest request, CancellationToken ct = default) =>
            Task.FromResult(new StoreStartupReport("test-double", "1", 1, StoreCapabilities.ConsumerTransactions, false));
        public Task<AcceptanceResult> AcceptAsync(WorkSubmission submission, CancellationToken ct = default)
        {
            var work = new WorkItem(Guid.NewGuid(), submission.Identity.Id, submission.Identity.Scope.Id, submission.MessageId,
                submission.Fingerprint, WorkState.Pending, 0, 0, 0, 0, DateTimeOffset.UtcNow, null, null, null);
            Items[work.Id] = work;
            _pending.Writer.TryWrite(new(work, Guid.NewGuid(), DateTimeOffset.UtcNow.AddMinutes(1), submission.CopyPayload()));
            return Task.FromResult(new AcceptanceResult(AcceptanceStatus.Accepted, work));
        }
        public Task<WorkItem?> FindAsync(WorkScope scope, Guid id, CancellationToken ct = default) =>
            Task.FromResult(Items.TryGetValue(id, out var work) && work.ScopeId == scope.Id ? work : null);
        public Task<WorkClaim?> ClaimNextAsync(WorkScope scope, Guid request, TimeSpan lease, CancellationToken ct = default)
        {
            if (Interlocked.Increment(ref Claims) <= FailedClaims) throw new IOException(Secret);
            return Task.FromResult(_pending.Reader.TryRead(out var work) ? work : null);
        }
        public async Task<ExecutionResult> ExecuteAsync(WorkClaim claim,
            Func<WorkItem, ReadOnlyMemory<byte>, Session, CancellationToken, ValueTask> handler, RetryPolicy policy, CancellationToken ct = default)
        {
            Interlocked.Increment(ref Executions);
            try { await handler(claim.Work, claim.Payload, new Session(), ct); }
            catch (Exception error)
            {
                Failures.Enqueue((error, policy.Classify(error)));
                var failed = claim.Work with { State = WorkState.RetryScheduled };
                Items[failed.Id] = failed;
                return new(ExecutionStatus.RetryScheduled, failed);
            }
            var work = claim.Work with { State = WorkState.Completed };
            Items[work.Id] = work;
            return new(ExecutionStatus.Completed, work);
        }
        public Task<ReplayResult> ReplayAsync(ReplayRequest request, CancellationToken ct = default) => throw new NotSupportedException();
    }
}
