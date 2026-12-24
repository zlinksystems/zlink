using System.Collections.Concurrent;
using System.Diagnostics;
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
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests.SameNodeJoinedCallbackFailure;

/// <summary>
/// Actor membership §4: OnJoinedActor runs after the Join has committed, so its exception does not
/// turn the committed Accepted into a failure.
/// </summary>
public sealed class SameNodeJoinedCallbackFailureTests(ITestOutputHelper output)
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(15);

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 0)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 1)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, int.MaxValue)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 0)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 1)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, int.MaxValue)]
    public async Task Same_node_join_stays_accepted(ZLinkUserSpotExecutionMode mode, int failures)
    {
        var probe = new JoinProbe { Failures = failures };
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
            if (mode == ZLinkUserSpotExecutionMode.PerActor)
                o.AddRelocationStore(new SynchronizedRelocationStore());
            var objects = o.AddRouteMesh("joined").Listen("tcp://127.0.0.1:0").Objects().Server();
            objects.AddEntrySpot<JEntry>();
            objects.AddActorFactory<JActor, JFactory>("actor", f => f.DisableRelocation());
            objects.AddSpotFactory<JRoom>(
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
            var room = "joined-room:" + Guid.NewGuid();
            var actor = "joined-actor:" + Guid.NewGuid();
            var client = app.Services.GetRequiredService<IZLinkActorClient>();
            await app
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(room, "room")
                .InMesh("joined")
                .Async();
            await app
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actor, "actor")
                .InMesh("joined")
                .Async();

            var started = Stopwatch.GetTimestamp();
            await client.RequestToActor(actor, new JJoin(room)).Async<JReply>();
            var completion = await probe.Completion.Task.WaitAsync(Limit);
            var completedMs = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
            string next;
            try
            {
                next = (
                    await client
                        .RequestToActor(actor, new JWhere())
                        .Async<JReply>()
                        .AsTask()
                        .WaitAsync(Limit)
                ).Text;
            }
            catch (Exception error)
            {
                next = $"{error.GetType().Name}: {error.Message}";
            }
            await Task.Delay(500);
            var read = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await app
                    .Services.GetRequiredService<ZLinkLocationRuntime>()
                    .Store.ReadAuthorityAsync(
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor),
                        CancellationToken.None
                    )
            );
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                    read.Snapshot.Payload.Span,
                    out var payload
                )
            );
            var members = app
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetMeshNodeRuntime("joined")
                .Spots.Single(item => item.SpotId == room)
                .JoinedActorCount;
            var text = completion is ZLinkActorJoinCompletion.Failed failed
                ? $"Failed({failed.Kind})"
                : completion.GetType().Name;
            Report(
                $"@@join same-node mode={mode} failures={(failures == int.MaxValue ? "always" : failures.ToString())} completion={text} afterMs={completedMs:F0} onJoined={probe.JoinedCount} next={next} member={members} store={payload.CurrentSpotKind}:{(payload.CurrentSpotId == room ? "room" : "other")} timeline=[{string.Join(", ", probe.Timeline.GroupBy(static item => item).Select(static item => $"{item.Key}x{item.Count()}"))}]"
            );
            Assert.Equal("Accepted", text);
            Assert.Equal("room", next);
            Assert.Equal(1, members);
            Assert.Equal(1, probe.JoinedCount);
            Assert.Contains("entry-left", probe.Timeline);
        }
        finally
        {
            await app.StopAsync();
        }
    }

    private void Report(string text)
    {
        output.WriteLine(text);
        if (Environment.GetEnvironmentVariable("DREP_OUT") is { Length: > 0 } path)
            File.AppendAllText(path, text + "\n");
    }
}

public sealed record JJoin(string Room);

public sealed record JWhere;

public sealed record JReply(string Text);

public sealed class JoinProbe
{
    public int Failures { get; init; }
    public int JoinedCount;
    public TaskCompletionSource<ZLinkActorJoinCompletion> Completion { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public ConcurrentQueue<string> Timeline { get; } = new();
}

public sealed class JActor(IZLinkActorContext context, JoinProbe probe) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;

    public ValueTask OnJoinCompletedAsync(ZLinkActorJoinCompletion completion, CancellationToken ct)
    {
        probe.Timeline.Enqueue("completed");
        probe.Completion.TrySetResult(completion);
        return ValueTask.CompletedTask;
    }
}

public sealed class JFactory(JoinProbe probe) : IZLinkActorFactory<JActor>
{
    public ValueTask<JActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct = default
    ) => ValueTask.FromResult(new JActor(context, probe));

    async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct
    ) => await CreateAsync(context, ct);
}

public sealed class JEntry(IZLinkEntrySpotContext context, JoinProbe probe)
    : IZLinkEntrySpot<JActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<JJoinHandler, JActor>();
        Context.Handlers.AddActorPacket<JEntryWhereHandler, JActor>();
    }

    public ValueTask OnJoinedActorAsync(JActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectActorAsync(JActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(JActor actor, CancellationToken ct)
    {
        probe.Timeline.Enqueue("entry-left");
        return ValueTask.CompletedTask;
    }
}

public sealed class JJoinHandler : IZLinkEntrySpotActorRequestHandler<JEntry, JActor, JJoin, JReply>
{
    public ValueTask<JReply> HandleAsync(
        JEntry spot,
        JActor actor,
        IZLinkMessageContext context,
        JJoin request,
        CancellationToken ct
    )
    {
        actor.Context.JoinSpot(request.Room).Timeout(TimeSpan.FromSeconds(3)).Defer();
        return ValueTask.FromResult(new JReply("ok"));
    }
}

public sealed class JEntryWhereHandler
    : IZLinkEntrySpotActorRequestHandler<JEntry, JActor, JWhere, JReply>
{
    public ValueTask<JReply> HandleAsync(
        JEntry spot,
        JActor actor,
        IZLinkMessageContext context,
        JWhere request,
        CancellationToken ct
    ) => ValueTask.FromResult(new JReply("entry"));
}

public sealed class JRoom(IZLinkSpotContext context, JoinProbe probe) : IZLinkSpot<JActor>
{
    public IZLinkSpotContext Context { get; } = context;

    public void Configure() => Context.Handlers.AddActorPacket<JRoomWhereHandler, JActor>();

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actor,
        ZLinkMessage request,
        CancellationToken ct
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(JActor actor, CancellationToken ct)
    {
        probe.Timeline.Enqueue("room-joined");
        return Interlocked.Increment(ref probe.JoinedCount) <= probe.Failures
            ? ValueTask.FromException(new InvalidOperationException("OnJoinedActor failed."))
            : ValueTask.CompletedTask;
    }

    public ValueTask OnDisconnectActorAsync(JActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(JActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class JRoomWhereHandler : IZLinkSpotActorRequestHandler<JRoom, JActor, JWhere, JReply>
{
    public ValueTask<JReply> HandleAsync(
        JRoom spot,
        JActor actor,
        IZLinkMessageContext context,
        JWhere request,
        CancellationToken ct
    ) => ValueTask.FromResult(new JReply("room"));
}
