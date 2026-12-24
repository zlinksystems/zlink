using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>Relocation flow §4.4 and location runtime §10 between two hosts.</summary>
public sealed class Drep3MoveTests(ITestOutputHelper output)
{
    private const string Mesh = RelocationBehaviorHost.MeshName;
    private const string SpotType = "drep3-spot";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(4);
    private static readonly TimeSpan AfterDeadline = TimeSpan.FromSeconds(12);

    public enum Unit
    {
        SpotWide,
        PerActor,
        Instance,
        Actor,
    }

    /// <summary>The Store write of the target that does not return.</summary>
    public enum Held
    {
        Prepare,
        Commit,
        None,
    }

    [Theory]
    [InlineData(Unit.SpotWide, Held.Prepare, 0, false)]
    [InlineData(Unit.PerActor, Held.Prepare, 0, false)]
    [InlineData(Unit.Instance, Held.Prepare, 0, false)]
    [InlineData(Unit.SpotWide, Held.Commit, 0, false)]
    [InlineData(Unit.PerActor, Held.Commit, 0, false)]
    [InlineData(Unit.Instance, Held.Commit, 0, false)]
    [InlineData(Unit.SpotWide, Held.Commit, 300, false)]
    [InlineData(Unit.PerActor, Held.Commit, 300, false)]
    [InlineData(Unit.Instance, Held.Commit, 300, false)]
    [InlineData(Unit.Actor, Held.Commit, 0, false)]
    [InlineData(Unit.Actor, Held.Commit, 300, false)]
    [InlineData(Unit.Actor, Held.Commit, 0, true)]
    [InlineData(Unit.Instance, Held.Commit, 0, true)]
    [InlineData(Unit.SpotWide, Held.Commit, 0, true)]
    [InlineData(Unit.SpotWide, Held.None, 0, false)]
    [InlineData(Unit.Instance, Held.None, 0, false)]
    [InlineData(Unit.Actor, Held.None, 0, false)]
    public async Task Unit_settles(Unit unit, Held held, int sourceWriteDelayMs, bool sentByTarget)
    {
        var id = $"drep3-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ExpectedDeliveryNode = "source" };
        if (held == Held.None && unit == Unit.Actor)
            trace = new RelocationBehaviorTrace { ExpectedDeliveryNode = "target" };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var probe = new CanonicalRelocationTransportProbe(trace);
        probe.ReleasePrepareCall.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var steps = new StepLog();
        RelocationBehaviorHost? target = null;
        Drep3Repository? targetStore = null;
        Task<ZLinkFrameworkRelocationResult>? relocation = null;
        Task? heldCall = null;
        IHost? caller = null;
        var source = await StartAsync("source");
        try
        {
            if (unit == Unit.Actor)
                Assert.IsType<ZLinkActorCreateResult.Created>(
                    await source
                        .Services.GetRequiredService<IZLinkActorManager>()
                        .GetOrCreate(id, RelocationBehaviorHost.ActorType)
                        .InMesh(Mesh)
                        .Request(new BehaviorCreate(7))
                        .Timeout(Limit)
                        .Async()
                );
            else if (unit != Unit.Instance)
                await source
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(id, SpotType)
                    .InMesh(Mesh)
                    .Request(ZLinkMessage.Empty)
                    .Timeout(Limit)
                    .Async();
            // RecordDelivery accepts one node, so the control of the Actor asks only after the move.
            if (held != Held.None || unit != Unit.Actor)
                Assert.Equal("source", await AskAsync(source, Limit));
            var initial = await AuthorityAsync();

            target = await StartAsync("target");
            await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);
            caller = StartCaller();
            await caller.StartAsync();
            var topology = caller.Services.GetRequiredService<IZLinkRouteMeshRuntime>();
            var connecting = Stopwatch.StartNew();
            while (topology.GetStatus(Mesh).Peers.Count(static peer => peer.State == ZLinkPeerState.Ready) < 2)
            {
                Assert.True(connecting.Elapsed < Limit, "setup: the caller has no peers");
                await Task.Delay(10);
            }
            targetStore = Drep3Repository.Install(target.Runtime.Registration.Locations, held, 0);
            var sourceStore = Drep3Repository.Install(
                source.Runtime.Registration.Locations,
                null,
                sourceWriteDelayMs
            );
            var clock = Stopwatch.StartNew();
            relocation = source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = Deadline,
                    }
                )
                .AsTask();
            // Setup: the target is ready, has the cutover, and is inside the held write.
            await probe.CutoverSendStarted.Task.WaitAsync(Limit);
            heldCall = SendWhileMovingAsync(sentByTarget ? target.Services : caller.Services);
            await Task.WhenAny(heldCall, Task.Delay(500));
            var heldAtCutover = Describe(heldCall);
            probe.ReleaseCutoverSend.TrySetResult();
            if (held != Held.None)
                await targetStore.Entered.Task.WaitAsync(Limit);
            Assert.True(clock.Elapsed < Deadline, $"setup took {clock.Elapsed}");

            await Task.WhenAny(relocation, Task.Delay(Deadline - clock.Elapsed + AfterDeadline));
            var outcome = !relocation.IsCompleted
                ? $"pending {clock.ElapsedMilliseconds} ms"
                : relocation.IsCompletedSuccessfully
                    ? $"{relocation.Result.Outcome}/{relocation.Result.Reason} at {clock.ElapsedMilliseconds} ms"
                    : $"{relocation.Exception!.InnerException!.GetType().Name}: {relocation.Exception.InnerException.Message}";
            var fromTarget = await AskAsync(target, TimeSpan.FromSeconds(4));
            var fromSource = await AskAsync(source, TimeSpan.FromSeconds(4));
            var ticks = steps.Ticks;
            await Task.Delay(300);
            var ticking = steps.Ticks - ticks;
            var current = await AuthorityAsync();
            var state = source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .Status.State;
            // The work the source held runs after the source takes the unit back.
            await Task.WhenAny(heldCall, Task.Delay(2000));
            var ran = Ran();
            var heldAfter = Describe(heldCall);
            // The Store answers the target again.
            targetStore.Release.TrySetResult();
            await Task.WhenAny(heldCall, Task.Delay(2000));
            await Task.Delay(500);
            var facts =
                $"relocation=[{outcome}] viaTarget=[{fromTarget}] viaSource=[{fromSource}] ran=[{ran}] ticks+{ticking} "
                + $"host={state} ownerIsSource={current.OwnerId == initial.OwnerId} "
                + $"heldCall=[{heldAtCutover} -> {heldAfter} -> {Describe(heldCall)}] ranAfterRelease=[{Ran()}] generation {initial.AuthorityOwnerGeneration}->{current.AuthorityOwnerGeneration} "
                + $"progress={current.Relocation?.Phase.ToString() ?? "none"} sourceStore=[{sourceStore.Summary}]";
            output.WriteLine($"@@FACT {unit}/{held}/{sourceWriteDelayMs}/{(sentByTarget ? "target" : "caller")} {facts}");
            if (held == Held.None)
            {
                Assert.True(
                    relocation.IsCompletedSuccessfully
                        && relocation.Result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                        && (unit == Unit.Actor ? ran.Contains("saved") : ran == "target:held"),
                    facts
                );
                return;
            }
            Assert.True(
                relocation.IsCompletedSuccessfully
                    && relocation.Result.Outcome == ZLinkFrameworkRelocationOutcome.Blocked
                    && fromTarget == "source"
                    && fromSource == "source"
                    && (unit == Unit.Actor ? ran.Contains("saved") : ran == "source:held")
                    && (unit is Unit.Actor or Unit.Instance || ticking > 0),
                facts
            );
        }
        finally
        {
            probe.ReleaseCutoverSend.TrySetResult();
            if (relocation is { IsCompleted: false })
                await source
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .ShutdownAsync(TimeSpan.FromMilliseconds(200))
                    .AsTask()
                    .WaitAsync(Limit);
            targetStore?.Release.TrySetResult();
            if (caller is not null)
            {
                await caller.StopAsync();
                caller.Dispose();
            }
            if (target is not null)
                await target.DisposeAsync();
            await source.DisposeAsync();
            if (heldCall is not null)
                await ((Task)heldCall.WaitAsync(Limit)).ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                );
        }

        string Ran() =>
            unit == Unit.Actor
                ? string.Join(",", trace.DeliveredMarkers)
                : string.Join(",", steps.Values);

        IHost StartCaller()
        {
            var builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders();
            builder.Services.AddZLinkFramework(options =>
            {
                options.AddLocationStore(store);
                options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
                options.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0").Objects().Client();
            });
            return builder.Build();
        }

        static string Describe(Task call) =>
            !call.IsCompleted ? "pending"
            : call.IsCompletedSuccessfully ? "completed"
            : $"{(call.Exception!.InnerException as ZLinkFrameworkException)?.Kind.ToString() ?? call.Exception.InnerException!.GetType().Name}: {call.Exception.InnerException!.Message}";

        // The relocating host admits no application call of its own.
        async Task SendWhileMovingAsync(IServiceProvider services)
        {
            if (unit == Unit.Actor)
            {
                await services
                    .GetRequiredService<IZLinkActorClient>()
                    .RequestToActor(id, new BehaviorWork("saved"))
                    .Timeout(Limit)
                    .Async<BehaviorAck>();
                return;
            }
            var call = services
                .GetRequiredService<IZLinkSpotClient>()
                .SendToSpot(id, new Drep3Step("held"));
            await (
                unit == Unit.Instance ? call.InstanceSpot(SpotType).InMesh(Mesh) : call
            ).Async();
        }

        async Task<string> AskAsync(RelocationBehaviorHost host, TimeSpan timeout)
        {
            var clock = Stopwatch.StartNew();
            try
            {
                if (unit == Unit.Actor)
                {
                    var ack = await host
                        .Services.GetRequiredService<IZLinkActorClient>()
                        .RequestToActor(id, new BehaviorWork("direct"))
                        .Timeout(timeout)
                        .Async<BehaviorAck>()
                        .AsTask()
                        .WaitAsync(timeout + timeout);
                    // RecordDelivery asserts the node that ran the work.
                    return ack.Marker == "direct" ? "source" : ack.Marker;
                }
                var call = host
                    .Services.GetRequiredService<IZLinkSpotClient>()
                    .RequestToSpot(id, new Drep3Owner())
                    .Timeout(timeout);
                return await (
                    unit == Unit.Instance ? call.InstanceSpot(SpotType).InMesh(Mesh) : call
                )
                    .Async<string>()
                    .AsTask()
                    .WaitAsync(timeout + timeout);
            }
            catch (Exception error)
            {
                return $"{(error as ZLinkFrameworkException)?.Kind.ToString() ?? error.GetType().Name} "
                    + $"after {clock.ElapsedMilliseconds} ms: {error.Message}";
            }
        }

        async Task<ZLinkAuthoritySnapshot> AuthorityAsync() =>
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await new ZLinkProviderLocationRepository(store).ReadAuthorityAsync(
                        unit == Unit.Actor
                            ? ZLinkActorAuthorityPayloadCodec.AuthorityKey(id)
                            : ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(id)
                    )
                )
                .Snapshot;

        Task<RelocationBehaviorHost> StartAsync(string node) =>
            RelocationBehaviorHost.StartAsync(
                node,
                trace,
                store,
                roots,
                registerTargetSpot: false,
                canonicalTransportProbe: probe,
                configureServices: services => services.AddSingleton(steps),
                configureObjects: objects =>
                {
                    if (unit == Unit.Instance)
                        objects.AddInstanceSpotFactory<Drep3InstanceSpot>(
                            SpotType,
                            static factory => factory.RecreateOnRelocation()
                        );
                    else if (unit != Unit.Actor)
                        objects.AddSpotFactory<Drep3Spot>(
                            SpotType,
                            factory =>
                                factory
                                    .ExecutionMode(
                                        unit == Unit.PerActor
                                            ? ZLinkUserSpotExecutionMode.PerActor
                                            : ZLinkUserSpotExecutionMode.SpotWide
                                    )
                                    .RecreateOnRelocation()
                        );
                }
            );
    }

    internal sealed class StepLog
    {
        private int _ticks;
        internal ConcurrentQueue<string> Values { get; } = new();
        internal int Ticks => Volatile.Read(ref _ticks);

        internal void Tick() => Interlocked.Increment(ref _ticks);
    }

    [ZLinkPacket("drep3-step")]
    internal sealed record Drep3Step(string Value);

    [ZLinkPacket("drep3-owner")]
    internal sealed record Drep3Owner;

    internal sealed class Drep3Spot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<StepHandler<Drep3Spot>>();
            Context.Handlers.AddPacket<OwnerHandler<Drep3Spot>>();
        }

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());

        public async ValueTask OnInitializeAsync(CancellationToken cancellationToken) =>
            await Context.AddTimer<TickHandler>(
                "tick",
                TimeSpan.FromMilliseconds(20),
                cancellationToken: cancellationToken
            );
    }

    internal sealed class Drep3InstanceSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<StepHandler<Drep3InstanceSpot>>();
            Context.Handlers.AddPacket<OwnerHandler<Drep3InstanceSpot>>();
        }
    }

    internal sealed class TickHandler(StepLog steps, BehaviorNode node)
        : IZLinkSpotTimerHandler<Drep3Spot>
    {
        public ValueTask HandleAsync(
            Drep3Spot spot,
            ZLinkTimerTick tick,
            CancellationToken cancellationToken
        )
        {
            if (node.Name == "source")
                steps.Tick();
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class StepHandler<TSpot>(StepLog steps, BehaviorNode node)
        : IZLinkSpotPacketHandler<TSpot, Drep3Step>
        where TSpot : class
    {
        public ValueTask HandleAsync(
            TSpot spot,
            IZLinkMessageContext context,
            Drep3Step message,
            CancellationToken cancellationToken
        )
        {
            steps.Values.Enqueue($"{node.Name}:{message.Value}");
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class OwnerHandler<TSpot>(BehaviorNode node)
        : IZLinkSpotRequestHandler<TSpot, Drep3Owner, string>
        where TSpot : class
    {
        public ValueTask<string> HandleAsync(
            TSpot spot,
            IZLinkMessageContext context,
            Drep3Owner request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(node.Name);
    }

    /// <summary>Holds one target write, or delays and records the source calls.</summary>
    public class Drep3Repository : DispatchProxy
    {
        private IZLinkLocationRepository _inner = null!;
        private Held? _held;
        private int _delayMs;
        private readonly ConcurrentDictionary<string, int> _seen = new();
        private readonly ConcurrentQueue<string> _order = new();
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal string Summary => string.Join("; ", _order.Select(key => $"{key} x{_seen[key]}"));

        internal static Drep3Repository Install(
            ZLinkLocationRegistration registration,
            Held? held,
            int delayMs
        )
        {
            var repository = Create<IZLinkLocationRepository, Drep3Repository>();
            var proxy = (Drep3Repository)repository;
            proxy._inner = registration.ResolveStore()!;
            proxy._held = held;
            proxy._delayMs = delayMs;
            registration._repository = repository;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            object? result;
            if (
                _held == Held.Prepare
                && method!.Name == nameof(IZLinkLocationRepository.PrepareAggregateAsync)
            )
                return HoldAsync<ZLinkAggregatePrepareResult>(method, args!);
            if (
                _held == Held.Commit
                && method!.Name == nameof(IZLinkLocationRepository.CommitAggregateAsync)
            )
                return HoldAsync<ZLinkAggregateCommitResult>(method, args!);
            if (
                _held == Held.Commit
                && method!.Name == nameof(IZLinkLocationRepository.CompareExchangeAuthorityAsync)
                && args![2]
                    is ZLinkAuthorityMutation.Put
                    {
                        GenerationTransition: ZLinkAuthorityGenerationTransition.NewOwner,
                    }
            )
                return HoldAsync<ZLinkAuthorityCompareExchangeResult>(method, args);
            try
            {
                result = method!.Invoke(_inner, args);
            }
            catch (TargetInvocationException error) when (error.InnerException is not null)
            {
                ExceptionDispatchInfo.Throw(error.InnerException);
                throw;
            }
            if (_held is not null)
                return result;
            var expired = args is not null && args.OfType<CancellationToken>().Any(static token => token.IsCancellationRequested);
            return result switch
            {
                ValueTask<ZLinkAggregateAbortResult> abort => ObserveAsync(abort, "abort", expired),
                ValueTask<ZLinkAuthorityReadResult> read when expired => ObserveAsync(read, "read", expired),
                ValueTask<ZLinkAuthorityCompareExchangeResult> write => ObserveAsync(
                    write,
                    $"write({((args![2] as ZLinkAuthorityMutation.Put)?.Relocation?.Phase.ToString() ?? "-")})",
                    expired
                ),
                _ => result,
            };
        }

        private async ValueTask<T> ObserveAsync<T>(ValueTask<T> call, string name, bool expired)
        {
            var key = expired ? $"{name}[token ended]" : name;
            try
            {
                var result = await call;
                Count($"{key}={(result is Enum ? result.ToString() : result!.GetType().Name)}");
                if (
                    _delayMs != 0
                    && (object?)result
                        is ZLinkAggregateAbortResult.Aborted
                            or ZLinkAggregateAbortResult.AlreadyAborted
                )
                    await Task.Delay(_delayMs);
                return result;
            }
            catch (Exception error)
            {
                Count($"{key}!{error.GetType().Name}");
                throw;
            }
        }

        private void Count(string key)
        {
            if (_seen.TryAdd(key, 1))
                _order.Enqueue(key);
            else
                _seen.AddOrUpdate(key, 1, static (_, count) => count + 1);
        }

        private async ValueTask<T> HoldAsync<T>(MethodInfo method, object?[] args)
        {
            Entered.TrySetResult();
            await Release.Task.WaitAsync(args.OfType<CancellationToken>().First());
            return await (ValueTask<T>)method.Invoke(_inner, args)!;
        }
    }
}
