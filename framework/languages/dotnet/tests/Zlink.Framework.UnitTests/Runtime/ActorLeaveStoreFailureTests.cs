using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests.ActorLeaveStoreFailure;

/// <summary>
/// One failed Location Store write while an Actor leaves its User Spot (#856). The Store and the
/// runtime must name the same Spot afterwards, whether or not the failed write was applied.
/// </summary>
public sealed class ActorLeaveStoreFailureTests(ITestOutputHelper output)
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public Task Leave_without_a_failure_moves_the_actor(ZLinkUserSpotExecutionMode mode) =>
        RunAsync(mode, StoreFault.None);

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public Task Leave_whose_write_was_not_applied_keeps_the_membership(
        ZLinkUserSpotExecutionMode mode
    ) => RunAsync(mode, StoreFault.BeforeWrite);

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public Task Leave_whose_write_was_applied_completes(ZLinkUserSpotExecutionMode mode) =>
        RunAsync(mode, StoreFault.AfterWrite);

    private async Task RunAsync(ZLinkUserSpotExecutionMode mode, StoreFault fault)
    {
        var store = new FaultStore(new ZLinkInMemoryProviderLocationStore());
        var probe = new LeaveProbe();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.AddLocationStore(store);
            if (mode == ZLinkUserSpotExecutionMode.PerActor)
                o.AddRelocationStore(new SynchronizedRelocationStore());
            var objects = o.AddRouteMesh("leave").Listen("tcp://127.0.0.1:0").Objects().Server();
            objects.AddEntrySpot<LEntry>();
            objects.AddActorFactory<LActor, LFactory>("actor", f => f.DisableRelocation());
            objects.AddSpotFactory<LRoom>(
                "room",
                f =>
                {
                    f.ExecutionMode(mode);
                    if (mode == ZLinkUserSpotExecutionMode.PerActor)
                        f.RecreateOnRelocation();
                    else
                        f.DisableRelocation();
                }
            );
        });
        using var app = builder.Build();
        await app.StartAsync();
        try
        {
            var room = "leave-room:" + Guid.NewGuid();
            var actor = "leave-actor:" + Guid.NewGuid();
            var client = app.Services.GetRequiredService<IZLinkActorClient>();
            await app
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(room, "room")
                .InMesh("leave")
                .Async();
            await app
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actor, "actor")
                .InMesh("leave")
                .Async();
            await client
                .RequestToActor(actor, new LJoin(room))
                .Async<LReply>()
                .AsTask()
                .WaitAsync(Limit);
            var before = await ObserveAsync();
            Assert.Equal("member=1 context=room handledBy=room store=User:room left=0", before);

            store.Arm(
                ZLinkProviderLocationRepository.AuthorityMetaKey(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor)
                ),
                fault
            );
            var first = (
                await client
                    .RequestToActor(actor, new LLeave())
                    .Async<LReply>()
                    .AsTask()
                    .WaitAsync(Limit)
            ).Text;
            Assert.Equal(fault == StoreFault.None ? 0 : 1, store.Failures);
            await SettleAsync();
            var afterFirst = await ObserveAsync();

            string second;
            try
            {
                await probe.Room!.Context.LeaveActorAsync(probe.Actor!).AsTask().WaitAsync(Limit);
                second = "ok";
            }
            catch (Exception error)
            {
                second = Describe(error);
            }
            await SettleAsync();
            var afterSecond = await ObserveAsync();

            string rejoin;
            try
            {
                await client
                    .RequestToActor(actor, new LJoin(room))
                    .Async<LReply>()
                    .AsTask()
                    .WaitAsync(Limit);
                rejoin = await ObserveAsync();
            }
            catch (Exception error)
            {
                rejoin = Describe(error);
            }

            string found;
            try
            {
                var spot = await app
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .FindSpotAsync(actor);
                var known = await app
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .FindAsync(actor);
                found =
                    $"actor={(known is null ? "missing" : "found")} spot={(spot is null ? "none" : spot.Value.SpotId == room ? "room" : "entry")}";
            }
            catch (Exception error)
            {
                found = Describe(error);
            }

            var actual = $"""
                first leave: {first}
                after first: {afterFirst}
                second leave: {second}
                after second: {afterSecond}
                join again: {rejoin}
                manager: {found}
                callbacks: {string.Join(", ", probe.Timeline)}
                """;
            Report($"@@856 mode={mode} fault={fault}\n{actual}");

            const string inEntry = "member=0 context=entry handledBy=entry store=Entry left=1";
            if (fault == StoreFault.BeforeWrite)
            {
                Assert.StartsWith(
                    "ZLinkFrameworkException(Unavailable)",
                    first,
                    StringComparison.Ordinal
                );
                Assert.Equal(before, afterFirst);
                Assert.Equal("ok", second);
            }
            else
            {
                Assert.Equal("ok", first);
                Assert.Equal(inEntry, afterFirst);
            }
            Assert.Equal(inEntry, afterSecond);

            async Task<string> ObserveAsync()
            {
                var runtime = app.Services.GetRequiredService<ZLinkFrameworkRuntime>();
                var activation = runtime
                    .GetMeshNodeRuntime("leave")
                    .Spots.Single(item => item.SpotId == room);
                var where = await client
                    .RequestToActor(actor, new LWhere())
                    .Async<LReply>()
                    .AsTask()
                    .WaitAsync(Limit);
                var read = await app
                    .Services.GetRequiredService<ZLinkLocationRuntime>()
                    .Store.ReadAuthorityAsync(
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor),
                        CancellationToken.None
                    );
                var stored = "missing";
                if (
                    read is ZLinkAuthorityReadResult.Found found
                    && ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                        found.Snapshot.Payload.Span,
                        out var payload
                    )
                )
                    stored =
                        payload.CurrentSpotKind == ZLinkSpotKind.User
                            ? "User:" + (payload.CurrentSpotId == room ? "room" : "other")
                            : payload.CurrentSpotKind.ToString();
                var context = probe.Actor!.Context.SpotId == room ? "room" : "entry";
                return $"member={activation.JoinedActorCount} context={context} handledBy={where.Text} store={stored} left={probe.LeaveCount}";
            }
        }
        finally
        {
            await app.StopAsync();
        }

        // OnLeaveActorAsync is a queued notification, so give a late one time to arrive.
        static Task SettleAsync() => Task.Delay(300);
    }

    internal static string Describe(Exception error) =>
        error is ZLinkFrameworkException framework
            ? $"{nameof(ZLinkFrameworkException)}({framework.Kind}): {error.Message}"
            : $"{error.GetType().Name}: {error.Message}";

    private void Report(string text)
    {
        output.WriteLine(text);
        if (Environment.GetEnvironmentVariable("DREP_OUT") is { Length: > 0 } path)
            File.AppendAllText(path, text + "\n");
    }

    private enum StoreFault
    {
        None,
        BeforeWrite,
        AfterWrite,
    }

    private sealed class FaultStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private readonly object _sync = new();
        private ZLinkStoreKey _key;
        private StoreFault _fault;
        private int _failures;

        public int Failures => Volatile.Read(ref _failures);

        public void Arm(ZLinkStoreKey key, StoreFault fault)
        {
            lock (_sync)
            {
                _key = key;
                _fault = fault;
            }
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            StoreFault fault;
            lock (_sync)
            {
                fault = request.Mutations.Any(item =>
                    item is ZLinkStoreMutation.Put put && put.Key == _key
                )
                    ? _fault
                    : StoreFault.None;
                if (fault != StoreFault.None)
                    _fault = StoreFault.None;
            }
            if (fault == StoreFault.None)
                return await inner.WriteAsync(request, cancellationToken);
            Interlocked.Increment(ref _failures);
            if (fault == StoreFault.AfterWrite)
                await inner.WriteAsync(request, cancellationToken);
            throw new IOException($"Controlled Store failure ({fault}).");
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}

public sealed record LJoin(string Room);

public sealed record LLeave;

public sealed record LWhere;

public sealed record LReply(string Text);

public sealed class LeaveProbe
{
    public LActor? Actor { get; set; }
    public LRoom? Room { get; set; }
    public int LeaveCount;
    public ConcurrentQueue<string> Timeline { get; } = new();
}

public sealed class LActor(IZLinkActorContext context, LeaveProbe probe) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;

    public ValueTask OnJoinCompletedAsync(ZLinkActorJoinCompletion completion, CancellationToken ct)
    {
        probe.Timeline.Enqueue(
            completion is ZLinkActorJoinCompletion.Failed failed
                ? $"join-failed({failed.Kind})"
                : "join-" + completion.GetType().Name
        );
        return ValueTask.CompletedTask;
    }
}

public sealed class LFactory(LeaveProbe probe) : IZLinkActorFactory<LActor>
{
    public ValueTask<LActor> CreateAsync(IZLinkActorContext context, CancellationToken ct = default)
    {
        probe.Actor = new LActor(context, probe);
        return ValueTask.FromResult(probe.Actor);
    }

    async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct
    ) => await CreateAsync(context, ct);
}

public sealed class LEntry(IZLinkEntrySpotContext context, LeaveProbe probe)
    : IZLinkEntrySpot<LActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<LJoinHandler, LActor>();
        Context.Handlers.AddActorPacket<LEntryWhereHandler, LActor>();
    }

    public ValueTask OnJoinedActorAsync(LActor actor, CancellationToken ct)
    {
        probe.Timeline.Enqueue("entry-joined");
        return ValueTask.CompletedTask;
    }

    public ValueTask OnDisconnectActorAsync(LActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(LActor actor, CancellationToken ct)
    {
        probe.Timeline.Enqueue("entry-left");
        return ValueTask.CompletedTask;
    }
}

public sealed class LJoinHandler : IZLinkEntrySpotActorRequestHandler<LEntry, LActor, LJoin, LReply>
{
    public ValueTask<LReply> HandleAsync(
        LEntry spot,
        LActor actor,
        IZLinkMessageContext context,
        LJoin request,
        CancellationToken ct
    )
    {
        actor.Context.JoinSpot(request.Room).Defer();
        return ValueTask.FromResult(new LReply("ok"));
    }
}

public sealed class LEntryWhereHandler
    : IZLinkEntrySpotActorRequestHandler<LEntry, LActor, LWhere, LReply>
{
    public ValueTask<LReply> HandleAsync(
        LEntry spot,
        LActor actor,
        IZLinkMessageContext context,
        LWhere request,
        CancellationToken ct
    ) => ValueTask.FromResult(new LReply("entry"));
}

public sealed class LRoom : IZLinkSpot<LActor>
{
    private readonly LeaveProbe _probe;

    public LRoom(IZLinkSpotContext context, LeaveProbe probe)
    {
        Context = context;
        _probe = probe;
        probe.Room = this;
    }

    public IZLinkSpotContext Context { get; }

    public void Configure()
    {
        Context.Handlers.AddActorPacket<LRoomWhereHandler, LActor>();
        Context.Handlers.AddActorPacket<LLeaveHandler, LActor>();
    }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actor,
        ZLinkMessage request,
        CancellationToken ct
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(LActor actor, CancellationToken ct)
    {
        _probe.Timeline.Enqueue("room-joined");
        return ValueTask.CompletedTask;
    }

    public ValueTask OnDisconnectActorAsync(LActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(LActor actor, CancellationToken ct)
    {
        Interlocked.Increment(ref _probe.LeaveCount);
        _probe.Timeline.Enqueue("room-left");
        return ValueTask.CompletedTask;
    }
}

public sealed class LRoomWhereHandler : IZLinkSpotActorRequestHandler<LRoom, LActor, LWhere, LReply>
{
    public ValueTask<LReply> HandleAsync(
        LRoom spot,
        LActor actor,
        IZLinkMessageContext context,
        LWhere request,
        CancellationToken ct
    ) => ValueTask.FromResult(new LReply("room"));
}

public sealed class LLeaveHandler : IZLinkSpotActorRequestHandler<LRoom, LActor, LLeave, LReply>
{
    public async ValueTask<LReply> HandleAsync(
        LRoom spot,
        LActor actor,
        IZLinkMessageContext context,
        LLeave request,
        CancellationToken ct
    )
    {
        try
        {
            await spot.Context.LeaveActorAsync(actor, ct);
            return new LReply("ok");
        }
        catch (Exception error)
        {
            return new LReply(ActorLeaveStoreFailureTests.Describe(error));
        }
    }
}
