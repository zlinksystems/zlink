using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;

internal sealed class Program
{
    internal static async Task WaitForFileAsync(
        string file,
        CancellationToken cancellationToken,
        TimeSpan? timeout = null
    )
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(timeout ?? TimeSpan.FromSeconds(60));
        while (!File.Exists(file))
            await Task.Delay(10, deadline.Token);
    }

    private static async Task Main(string[] args)
    {
        var options = TestHostOptions.Parse(args);
        if (options.Mode == "login-admission-queue-connector")
        {
            await LoginAdmissionQueue.ConnectAsync(options);
            return;
        }
        if (options.Mode == "login-admission-connector")
        {
            await LoginAdmission.ConnectAsync(
                options.StreamEndpoint
                    ?? throw new InvalidOperationException("Missing --stream-endpoint.")
            );
            return;
        }
        var readyFilePath = options.ReadyFilePath;

        Console.SetOut(
            TextWriter.Synchronized(
                new StreamWriter(Console.OpenStandardOutput(), new UTF8Encoding(false))
                {
                    AutoFlush = true,
                }
            )
        );

        var builder = Host.CreateApplicationBuilder(args);
        builder.Logging.ClearProviders();

        using var events = new TestHostEventSink(options.EventFilePath);
        builder.Services.AddSingleton(events);
        TestHostScenarioConfigurator.Configure(builder.Services, options, events);
        builder.Services.AddHostedService(provider => new ReadySignalHostedService(
            provider.GetRequiredService<IHostApplicationLifetime>(),
            readyFilePath,
            options.StopFilePath,
            options,
            provider
        ));

        using var host = builder.Build();
        _ = host.Services.GetService<TestHostMessageFlowListener>();
        await host.RunAsync();
    }
}

internal sealed class ChannelStartupPublishHostedService(
    IZLinkFanoutClient publisher,
    string channelName,
    string topic,
    string value
) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            await publisher
                .Publish(channelName, topic, new TestHostPublishedEvent(value))
                .Async(stoppingToken);

            try
            {
                await Task.Delay(TimeSpan.FromMilliseconds(200), stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
        }
    }
}

internal sealed class ChannelClientStartupRequestHostedService(
    IZLinkRouteClient client,
    TestHostEventSink sink,
    string channelName,
    string value,
    string? metadataValue,
    TimeSpan requestTimeout
) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var request = client.RequestToChannel(channelName, new TestHostProfileRequest(value));
        if (metadataValue is not null)
            request.Metadata("tenant-id", metadataValue);
        var submitted = Stopwatch.StartNew();
        TestHostProfileReply reply;
        try
        {
            reply = await request
                .Timeout(requestTimeout)
                .Async<TestHostProfileReply>(cancellationToken);
        }
        catch (ZLinkFrameworkException exception)
        {
            sink.Append(
                $"channel-client-error|{TestHostErrorWire.Name(exception.Kind)}|{exception.Message}"
            );
            throw;
        }
        sink.Append($"channel-client-elapsed-ms|{submitted.ElapsedMilliseconds}");
        sink.Append($"channel-client-reply|{reply.Value}");
        if (metadataValue is not null)
            await client
                .SendToChannel(channelName, new TestHostProfileSend(value + "-send"))
                .Metadata("tenant-id", metadataValue)
                .Async();
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }
}

/// <summary>
/// Entry-spot actor relocation scenario (spec 28-relocation-flow.ko.md:589-591):
/// the actor is created via the entry spot's OnCreateActorAsync, which is
/// the JoinEntrySpot admission-free placement (spec 15-spot-actor.ko.md:489)
/// -- no OnActorJoin roundtrip, the only join shape usable cross-language
/// today. A whole-node RelocateAsync() drain then moves it to the peer node,
/// and a post-relocation probe confirms it answers on the new owner.
/// </summary>
internal sealed class RelocationActor(
    string actorId,
    IZLinkActorContext context,
    TestHostEventSink sink,
    SealedJoinObservation? sealedJoin
) : IZLinkActor
{
    public string InstanceId { get; } = Guid.NewGuid().ToString("N");
    public int CreationCount { get; } = OutageActorObservations.Created(actorId);
    public string ActorId { get; } = actorId;
    public IZLinkActorContext Context { get; } = context;
    public byte[] ApplicationState { get; set; } = [];
    public int StateVersion { get; set; }

    public ValueTask OnJoinCompletedAsync(
        ZLinkActorJoinCompletion completion,
        CancellationToken cancellationToken
    )
    {
        if (completion is ZLinkActorJoinCompletion.Accepted accepted)
            sealedJoin?.FailCompletion(ActorId, accepted.Actor.NodeRid.ToString());
        if (completion is ZLinkActorJoinCompletion.Failed failed)
            sink.Append($"user-spot-join-failed|kind={failed.Kind}|actor={ActorId}");
        return ValueTask.CompletedTask;
    }
}

internal sealed class RelocationActorFactory(
    TestHostEventSink sink,
    SealedJoinObservation? sealedJoin = null
) : IZLinkActorFactory<RelocationActor>
{
    public ValueTask<RelocationActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken cancellationToken = default
    )
    {
        return ValueTask.FromResult(
            new RelocationActor(context.ActorId, context, sink, sealedJoin)
        );
    }
}

internal sealed class RelocationActorAdapter : IZLinkActorRelocationAdapter<RelocationActor>
{
    public ValueTask<byte[]> CaptureAsync(
        RelocationActor actor,
        CancellationToken cancellationToken
    )
    {
        using var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream);
        writer.Write(actor.StateVersion);
        writer.Write(actor.ApplicationState.Length);
        writer.Write(actor.ApplicationState);
        return ValueTask.FromResult(stream.ToArray());
    }

    public ValueTask RestoreAsync(
        RelocationActor actor,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken
    )
    {
        // Node's cross-language relocation host writes its fixture state as
        // JSON metadata, a newline, then the byte-exact application body.
        // Keep the native little-endian fixture form for .NET sources while
        // accepting that published Node test-host representation here.
        var encoded = payload.Span;
        if (!encoded.IsEmpty && encoded[0] == (byte)'{')
        {
            var separator = encoded.IndexOf((byte)'\n');
            if (separator < 0)
                throw new InvalidDataException("Node relocation payload header is missing.");
            using var header = JsonDocument.Parse(encoded[..separator].ToArray());
            actor.StateVersion = header.RootElement.GetProperty("stateVersion").GetInt32();
            var nodeLength = header.RootElement.GetProperty("applicationStateBytes").GetInt32();
            actor.ApplicationState = encoded[(separator + 1)..].ToArray();
            if (actor.ApplicationState.Length != nodeLength)
                throw new InvalidDataException(
                    "Node relocation application state size changed during restore."
                );
            return ValueTask.CompletedTask;
        }
        using var stream = new MemoryStream(payload.ToArray());
        using var reader = new BinaryReader(stream);
        actor.StateVersion = reader.ReadInt32();
        var length = reader.ReadInt32();
        actor.ApplicationState = reader.ReadBytes(length);
        if (actor.ApplicationState.Length != length)
            throw new InvalidOperationException(
                "relocation application state size changed during restore"
            );
        return ValueTask.CompletedTask;
    }
}

internal sealed record CrossLangActorCreateReq(int StateVersion, int ApplicationStateBytes);

internal sealed record CrossLangProbeReq(string Marker);

internal sealed record CrossLangProbeRes(
    string NodeRid,
    int StateVersion,
    int ApplicationStateBytes,
    string Marker
);

internal sealed class RelocationEntrySpot(
    IZLinkEntrySpotContext context,
    TestHostEventSink sink,
    UserSpotJoinObserver? observer = null
) : IZLinkEntrySpot<RelocationActor>
{
    public const string ActorType = "cross-lang-relocation-actor-type";

    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddHandler<RelocationProbeHandler>();
        Context.Handlers.AddHandler<BeginUserSpotJoinHandler>();
        Context.Handlers.AddHandler<SourceUserSpotProbeHandler>();
        Context.Handlers.AddHandler<OutageProbeHandler>();
    }

    public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
        RelocationActor actor,
        ZLinkMessage createRequest,
        CancellationToken cancellationToken
    )
    {
        if (!createRequest.IsEmpty)
        {
            var request = createRequest.Decode<CrossLangActorCreateReq>();
            actor.StateVersion = request.StateVersion;
            var state = new byte[Math.Max(0, request.ApplicationStateBytes)];
            for (var index = 0; index < state.Length; index++)
                state[index] = (byte)(index % 251);
            actor.ApplicationState = state;
        }
        return ValueTask.FromResult(ZLinkActorCreateResponse.Accept());
    }

    // The Entry Spot callback observes the committed membership after a remote join.
    public ValueTask OnJoinedActorAsync(RelocationActor actor, CancellationToken cancellationToken)
    {
        sink.Append($"entry-spot-joined|actor={actor.ActorId}|nodeRid={Context.NodeRid}");
        observer?.Complete();
        return ValueTask.CompletedTask;
    }

    public ValueTask OnLeaveActorAsync(RelocationActor actor, CancellationToken cancellationToken)
    {
        _ = actor;
        return ValueTask.CompletedTask;
    }
}

internal sealed class RelocationProbeHandler(TestHostEventSink sink)
    : IZLinkEntrySpotActorRequestHandler<
        RelocationEntrySpot,
        RelocationActor,
        CrossLangProbeReq,
        CrossLangProbeRes
    >
{
    public ValueTask<CrossLangProbeRes> HandleAsync(
        RelocationEntrySpot entrySpot,
        RelocationActor actor,
        IZLinkMessageContext context,
        CrossLangProbeReq request,
        CancellationToken cancellationToken
    )
    {
        var nodeRid = entrySpot.Context.NodeRid.ToString();
        sink.Append($"entry-spot-probe-served|node={nodeRid}|actor={actor.ActorId}");
        return ValueTask.FromResult(
            new CrossLangProbeRes(
                nodeRid,
                actor.StateVersion,
                actor.ApplicationState.Length,
                request.Marker
            )
        );
    }
}

internal sealed record UserSpotCreateReq(string Marker);

internal sealed record BeginUserSpotJoinReq(string TargetSpotId, string Marker);

internal sealed record UserSpotJoinReq(string Marker);

internal sealed record BeginEntrySpotJoinReq(string Marker);

internal sealed record EntrySpotJoinReq(string Marker);

internal sealed record UserSpotJoinRes(
    bool Accepted,
    string ActorId,
    string SpotId,
    string NodeRid,
    string Marker
);

internal sealed record UserSpotProbeReq(string Marker);

internal sealed record UserSpotLateSend(string Marker);

internal sealed record UserSpotProbeRes(
    string ActorId,
    string SpotId,
    string NodeRid,
    int StateVersion,
    string Marker
);

internal sealed record UserSpotDiscoveryProbeReq(string Marker);

internal sealed record UserSpotDiscoveryProbeRes(string Marker, string NodeRid);

internal sealed class BeginUserSpotJoinHandler
    : IZLinkEntrySpotActorRequestHandler<
        RelocationEntrySpot,
        RelocationActor,
        BeginUserSpotJoinReq,
        UserSpotJoinRes
    >
{
    public ValueTask<UserSpotJoinRes> HandleAsync(
        RelocationEntrySpot entrySpot,
        RelocationActor actor,
        IZLinkMessageContext context,
        BeginUserSpotJoinReq request,
        CancellationToken cancellationToken
    )
    {
        _ = context;
        cancellationToken.ThrowIfCancellationRequested();
        actor
            .Context.JoinSpot(request.TargetSpotId, new UserSpotJoinReq(request.Marker))
            .Timeout(TimeSpan.FromSeconds(30))
            .Defer();
        return ValueTask.FromResult(
            new UserSpotJoinRes(
                true,
                actor.ActorId,
                request.TargetSpotId,
                entrySpot.Context.NodeRid.ToString(),
                request.Marker
            )
        );
    }
}

internal sealed class BeginEntrySpotJoinHandler
    : IZLinkSpotActorRequestHandler<
        RelocationUserSpot,
        RelocationActor,
        BeginEntrySpotJoinReq,
        UserSpotJoinRes
    >
{
    public ValueTask<UserSpotJoinRes> HandleAsync(
        RelocationUserSpot spot,
        RelocationActor actor,
        IZLinkMessageContext context,
        BeginEntrySpotJoinReq request,
        CancellationToken cancellationToken
    )
    {
        _ = context;
        cancellationToken.ThrowIfCancellationRequested();
        actor
            .Context.JoinEntrySpot(new EntrySpotJoinReq(request.Marker))
            .Timeout(TimeSpan.FromSeconds(30))
            .Defer();
        return ValueTask.FromResult(
            new UserSpotJoinRes(
                true,
                actor.ActorId,
                spot.Context.SpotId,
                spot.Context.NodeRid.ToString(),
                request.Marker
            )
        );
    }
}

// Answers the owner probe while the Actor is a member of this node's Entry Spot,
// like the Node, Java and C++ source Entry Spots.
internal sealed class SourceUserSpotProbeHandler
    : IZLinkEntrySpotActorRequestHandler<
        RelocationEntrySpot,
        RelocationActor,
        UserSpotProbeReq,
        UserSpotProbeRes
    >
{
    public ValueTask<UserSpotProbeRes> HandleAsync(
        RelocationEntrySpot entrySpot,
        RelocationActor actor,
        IZLinkMessageContext context,
        UserSpotProbeReq request,
        CancellationToken cancellationToken
    )
    {
        _ = context;
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(
            new UserSpotProbeRes(
                actor.ActorId,
                "",
                entrySpot.Context.NodeRid.ToString(),
                actor.StateVersion,
                request.Marker
            )
        );
    }
}

internal sealed class UserSpotJoinObserver
{
    private readonly TaskCompletionSource _joined = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    public Task Joined => _joined.Task;

    public void Complete() => _joined.TrySetResult();
}

internal sealed class RelocationUserSpot(
    IZLinkSpotContext context,
    TestHostEventSink sink,
    UserSpotJoinObserver observer,
    TestHostOptions options
) : IZLinkSpot<RelocationActor>
{
    public const string SpotType = "cross-lang-relocation-user-spot-type";

    public IZLinkSpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddHandler<UserSpotProbeHandler>();
        Context.Handlers.AddHandler<UserSpotLateSendHandler>();
        Context.Handlers.AddHandler<BeginEntrySpotJoinHandler>();
        if (options is { PublishTopic: { } topic, MeshName: { } meshName })
        {
            Context.Handlers.AddSubscribe<SpotPublishHandler>(meshName, topic);
        }
    }

    public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        _ = request.IsEmpty ? null : request.Decode<UserSpotCreateReq>();
        return ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());
    }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var join = request.Decode<UserSpotJoinReq>();
        var nodeRid = Context.NodeRid.ToString();
        sink.Append($"user-spot-admission|accepted=true|actor={actorId}|spot={Context.SpotId}");
        return ValueTask.FromResult(
            ZLinkSpotActorJoinResult.Accept(
                new UserSpotJoinRes(true, actorId, Context.SpotId, nodeRid, join.Marker)
            )
        );
    }

    public ValueTask OnJoinedActorAsync(RelocationActor actor, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        sink.Append(
            $"user-spot-joined|actor={actor.ActorId}|spot={Context.SpotId}|nodeRid={Context.NodeRid}"
        );
        observer.Complete();
        return ValueTask.CompletedTask;
    }

    public ValueTask OnLeaveActorAsync(RelocationActor actor, CancellationToken cancellationToken)
    {
        _ = actor;
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.CompletedTask;
    }
}

internal sealed class SpotPublishHandler(TestHostEventSink sink)
    : IZLinkSpotSubscriptionHandler<RelocationUserSpot, TestHostPublishedEvent>
{
    public ValueTask HandleAsync(
        RelocationUserSpot spot,
        TestHostPublishedEvent message,
        ZLinkPublishMessageContext context,
        CancellationToken cancellationToken
    )
    {
        sink.Append(
            $"spot-publish-received|{message.Value}|metadata={context.Metadata.Find("spot-publish-key") ?? "missing"}"
        );
        return ValueTask.CompletedTask;
    }
}

internal sealed class SpotPublishMarkerHandler(TestHostEventSink sink)
    : IZLinkSpotPacketHandler<RelocationUserSpot, TestHostProfileSend>
{
    public ValueTask HandleAsync(
        RelocationUserSpot spot,
        IZLinkMessageContext context,
        TestHostProfileSend message,
        CancellationToken cancellationToken
    )
    {
        sink.Append($"spot-publish-marker|{message.Value}");
        return ValueTask.CompletedTask;
    }
}

internal sealed class UserSpotProbeHandler(TestHostEventSink sink)
    : IZLinkSpotActorRequestHandler<
        RelocationUserSpot,
        RelocationActor,
        UserSpotProbeReq,
        UserSpotProbeRes
    >
{
    public ValueTask<UserSpotProbeRes> HandleAsync(
        RelocationUserSpot spot,
        RelocationActor actor,
        IZLinkMessageContext context,
        UserSpotProbeReq request,
        CancellationToken cancellationToken
    )
    {
        _ = context;
        cancellationToken.ThrowIfCancellationRequested();
        OutageActorObservations.Enter(actor.ActorId, request.Marker);
        var nodeRid = spot.Context.NodeRid.ToString();
        sink.Append($"user-spot-probe-served|nodeRid={nodeRid}|actor={actor.ActorId}");
        return ValueTask.FromResult(
            new UserSpotProbeRes(
                actor.ActorId,
                spot.Context.SpotId,
                nodeRid,
                actor.StateVersion,
                request.Marker
            )
        );
    }
}

internal sealed class UserSpotLateSendHandler(TestHostEventSink sink)
    : IZLinkSpotActorSendHandler<RelocationUserSpot, RelocationActor, UserSpotLateSend>
{
    public ValueTask HandleAsync(
        RelocationUserSpot spot,
        RelocationActor actor,
        IZLinkMessageContext context,
        UserSpotLateSend message,
        CancellationToken cancellationToken
    )
    {
        sink.Append($"late-actor-send-executed|actor={actor.ActorId}|marker={message.Marker}");
        return ValueTask.CompletedTask;
    }
}

internal sealed class UserSpotTargetHostedService(
    IZLinkFrameworkRuntime runtime,
    IZLinkSpotManager spots,
    IZLinkActorClient actors,
    IZLinkRouteClient routes,
    IZLinkRouteMeshRuntime routeMesh,
    IZLinkRouteMeshRuntimeOptions runtimeOptions,
    UserSpotJoinObserver observer,
    TestHostEventSink sink,
    string spotId,
    string actorId,
    string meshName,
    string? sourceNodeRid,
    int placementWeight,
    SealedJoinObservation? sealedJoin,
    string? restartFilePath
) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var serving = false;
        await foreach (var observed in runtime.ObserveAsync(cancellationToken))
        {
            if (observed.Status.State == ZLinkFrameworkRuntimeState.Serving)
            {
                serving = true;
                break;
            }

            if (
                observed.Status.State
                is ZLinkFrameworkRuntimeState.Error
                    or ZLinkFrameworkRuntimeState.Stopped
            )
            {
                throw new InvalidOperationException(
                    $"Framework runtime reached {observed.Status.State} before serving."
                );
            }
        }
        if (!serving)
        {
            throw new InvalidOperationException(
                "Framework runtime observation ended before serving."
            );
        }

        var created = await spots
            .GetOrCreate(spotId, RelocationUserSpot.SpotType)
            .InMesh(meshName)
            .Request(new UserSpotCreateReq("cross-language-user-spot"))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async(cancellationToken);
        var targetNodeRid = created.Spot.NodeRid.ToString();
        // Apply the requested placement weight after creating the fixed User Spot locally.
        runtimeOptions.Mesh(meshName).PlacementWeight = placementWeight;
        sink.Append(
            $"user-spot-created|spot={created.Spot.SpotId}|nodeRid={targetNodeRid}|state={created.State}"
        );
        // Discovery still runs when the harness has no peer RID, including after a restart.
        if (sourceNodeRid is { } peerRid)
            _ = ObserveSourcePeerAsync(peerRid, cancellationToken);
        if (sealedJoin is null)
            _ = ProbeAsync(targetNodeRid, cancellationToken);
    }

    private async Task ObserveSourcePeerAsync(
        string expectedNodeRid,
        CancellationToken cancellationToken
    )
    {
        var peerRid = RoutingId.From(expectedNodeRid);
        while (!cancellationToken.IsCancellationRequested)
        {
            var status = routeMesh.GetStatus(meshName);
            if (status.ReadyPeerCount > 0)
            {
                try
                {
                    var reply = await routes
                        .RequestToNode(
                            meshName,
                            peerRid,
                            new UserSpotDiscoveryProbeReq("reciprocal-discovery")
                        )
                        .Timeout(TimeSpan.FromSeconds(2))
                        .Async<UserSpotDiscoveryProbeRes>(cancellationToken);
                    if (StringComparer.Ordinal.Equals(reply.NodeRid, expectedNodeRid))
                    {
                        sink.Append(
                            $"user-spot-source-peer-ready|ready=true|peers={status.ReadyPeerCount}"
                        );
                        return;
                    }
                }
                catch (ZLinkFrameworkException) { }
            }
            await Task.Delay(TimeSpan.FromMilliseconds(100), cancellationToken);
        }
    }

    private async Task ProbeAsync(string targetNodeRid, CancellationToken cancellationToken)
    {
        await observer.Joined.WaitAsync(TimeSpan.FromSeconds(75), cancellationToken);
        bool IsLocalOwner(string nodeRid) => StringComparer.Ordinal.Equals(nodeRid, targetNodeRid);

        var (reply, failure) = await ProbeOwnerAsync(
            actorId,
            "target-owner-probe",
            IsLocalOwner,
            cancellationToken
        );
        if (reply is null)
        {
            sink.Append(
                $"user-spot-probe-timeout|targetRid={targetNodeRid}|failure={failure ?? "none"}"
            );
            return;
        }

        sink.Append(
            $"user-spot-probe|nodeRid={reply.NodeRid}|targetRid={targetNodeRid}"
                + $"|actor={reply.ActorId}|stateVersion={reply.StateVersion}"
        );
        if (restartFilePath is { } restartFile)
            await EntryJoinBackAsync(restartFile, targetNodeRid, cancellationToken);
    }

    private async Task EntryJoinBackAsync(
        string restartFile,
        string ownNodeRid,
        CancellationToken cancellationToken
    )
    {
        bool IsLocalOwner(string nodeRid) => StringComparer.Ordinal.Equals(nodeRid, ownNodeRid);

        await BeginEntryJoinAsync(actorId, "join", cancellationToken);
        var (joined, firstFailure) = await ProbeOwnerAsync(
            actorId,
            "entry-join-probe",
            nodeRid => !IsLocalOwner(nodeRid),
            cancellationToken
        );
        if (joined is null)
        {
            sink.Append($"entry-join-probe-timeout|actor={actorId}|last={firstFailure ?? "none"}");
            return;
        }
        sink.Append(
            $"entry-join-probe|actor={actorId}|nodeRid={joined.NodeRid}|originRid={ownNodeRid}"
        );

        var restartActorId = EntrySpotJoinOptions.RestartActorId(actorId);
        var (beforeRestart, restartFailure) = await ProbeOwnerAsync(
            restartActorId,
            "entry-join-probe",
            IsLocalOwner,
            cancellationToken
        );
        if (beforeRestart is null)
        {
            sink.Append(
                $"entry-join-probe-timeout|actor={restartActorId}|last={restartFailure ?? "none"}"
            );
            return;
        }
        await Program.WaitForFileAsync(restartFile, cancellationToken, TimeSpan.FromSeconds(180));
        await BeginEntryJoinAsync(restartActorId, "restart", cancellationToken);
    }

    private async Task BeginEntryJoinAsync(
        string id,
        string phase,
        CancellationToken cancellationToken
    )
    {
        var reply = await actors
            .RequestToActor(id, new BeginEntrySpotJoinReq(phase))
            .Timeout(TimeSpan.FromSeconds(45))
            .Async<UserSpotJoinRes>(cancellationToken);
        sink.Append(
            $"entry-join-request-reply|phase={phase}|accepted={reply.Accepted.ToString().ToLowerInvariant()}|actor={reply.ActorId}"
        );
    }

    private async Task<(UserSpotProbeRes? Reply, string? Failure)> ProbeOwnerAsync(
        string id,
        string marker,
        Func<string, bool> isExpectedOwner,
        CancellationToken cancellationToken
    )
    {
        var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(90);
        string? failure = null;
        while (DateTimeOffset.UtcNow < deadline && !cancellationToken.IsCancellationRequested)
        {
            try
            {
                var reply = await actors
                    .RequestToActor(id, new UserSpotProbeReq(marker))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<UserSpotProbeRes>(cancellationToken);
                if (isExpectedOwner(reply.NodeRid))
                    return (reply, null);
                failure = $"unexpected-owner:{reply.NodeRid}";
            }
            catch (ZLinkFrameworkException error)
            {
                failure = $"{error.Kind}:{error.Message}";
            }
            await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
        }
        return (null, failure);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

internal sealed class UserSpotSourceHostedService(
    IZLinkActorManager actors,
    IZLinkActorClient actorClient,
    IZLinkRouteMeshRuntime routeMesh,
    TestHostEventSink sink,
    string actorId,
    string spotId,
    string meshName,
    IZLinkRouteMeshRuntimeOptions runtimeOptions,
    int placementWeight,
    OutageLocationStore? outage,
    string? startFilePath,
    string? restartActorId,
    IZLinkSpotPublisherClient publisher,
    IZLinkSpotClient spots,
    string? publishTopic
) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _ = RunAsync(cancellationToken);
        return Task.CompletedTask;
    }

    private async Task RunAsync(CancellationToken cancellationToken)
    {
        var discoveryDeadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(60);
        while (routeMesh.GetStatus(meshName).ReadyPeerCount == 0)
        {
            if (DateTimeOffset.UtcNow >= discoveryDeadline)
                throw new TimeoutException(
                    "automatic RouteMesh discovery did not admit the Node target"
                );
            await Task.Delay(TimeSpan.FromMilliseconds(100), cancellationToken);
        }
        sink.Append("user-spot-source-peer-ready|ready=true");

        // --placement-weight 0 takes this node out of the candidate set of its
        // own Actor placement, so the create must be admitted by the foreign
        // node. The descriptor update reaches the Location Store before the
        // placement query below reads it back.
        if (placementWeight != 100)
        {
            runtimeOptions.Mesh(meshName).PlacementWeight = placementWeight;
            sink.Append($"user-spot-source-placement-weight|weight={placementWeight}");
        }

        if (startFilePath is not null)
            await Program.WaitForFileAsync(startFilePath, cancellationToken);

        if (publishTopic is not null)
        {
            await PublishToSpotsAsync(publishTopic, cancellationToken);
            return;
        }

        if (
            Environment.GetEnvironmentVariable("ZLINK_CROSS_LATE_REQUEST_TIMEOUT_MS") is { } timeout
        )
        {
            await ProbeSealedActorAsync(timeout, startFilePath + ".request", cancellationToken);
            return;
        }

        var created = await CreateActorAsync(actorId, cancellationToken);
        var status = created switch
        {
            ZLinkActorCreateResult.Created => "created",
            ZLinkActorCreateResult.Existing => "existing",
            ZLinkActorCreateResult.Rejected => "rejected",
            _ => "unknown",
        };
        var nodeRid = created switch
        {
            ZLinkActorCreateResult.Created value => value.Actor.NodeRid.ToString(),
            ZLinkActorCreateResult.Existing value => value.Actor.NodeRid.ToString(),
            _ => "none",
        };
        sink.Append($"user-spot-source-actor-created|status={status}|node={nodeRid}");

        if (outage is not null)
        {
            outage.SourceCreated.TrySetResult();
            await outage.Relocate.Task.WaitAsync(cancellationToken);
        }

        var reply = await RequestUserSpotJoinAsync(actorId, cancellationToken);
        if (outage is not null)
        {
            if (!reply.Accepted)
                throw new InvalidOperationException("Outage relocation Join was rejected.");
            outage.JoinCompleted.TrySetResult();
        }

        if (restartActorId is { } secondId)
        {
            var second = await CreateActorAsync(secondId, cancellationToken);
            sink.Append(
                $"entry-join-restart-actor-created|status={(second is ZLinkActorCreateResult.Created ? "created" : "other")}"
            );
            await RequestUserSpotJoinAsync(secondId, cancellationToken);
        }
    }

    // Each round is one publish and one Spot send to the subscribing Spot. A
    // later marker that arrives without the publish proves the publish was lost.
    private async Task PublishToSpotsAsync(string topic, CancellationToken cancellationToken)
    {
        for (var round = 1; round <= 3; round++)
        {
            var value = round.ToString(CultureInfo.InvariantCulture);
            await ObserveSendAsync(
                $"spot-publish-sent|{value}",
                publisher
                    .Publish(meshName, topic, new TestHostPublishedEvent(value))
                    .Metadata("spot-publish-key", "spot-publish-value")
                    .Async(cancellationToken)
            );
            await Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken);
            await ObserveSendAsync(
                $"spot-publish-marker-sent|{value}",
                spots.SendToSpot(spotId, new TestHostProfileSend(value)).Async()
            );
        }
    }

    private async Task ObserveSendAsync(string marker, ValueTask send)
    {
        try
        {
            await send;
            sink.Append($"{marker}|ok");
        }
        catch (ZLinkFrameworkException failure)
        {
            sink.Append($"{marker}|{failure.Kind}:{failure.Message}");
        }
    }

    private ValueTask<ZLinkActorCreateResult> CreateActorAsync(
        string id,
        CancellationToken cancellationToken
    ) =>
        actors
            .GetOrCreate(id, RelocationEntrySpot.ActorType)
            .Request(new CrossLangActorCreateReq(7, 4))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async(cancellationToken);

    private async Task<UserSpotJoinRes> RequestUserSpotJoinAsync(
        string id,
        CancellationToken cancellationToken
    )
    {
        var reply = await actorClient
            .RequestToActor(id, new BeginUserSpotJoinReq(spotId, "canonical-28"))
            .Timeout(TimeSpan.FromSeconds(45))
            .Async<UserSpotJoinRes>(cancellationToken);
        sink.Append(
            $"user-spot-join-request-reply|accepted={reply.Accepted.ToString().ToLowerInvariant()}"
                + $"|actor={reply.ActorId}|spot={reply.SpotId}"
        );
        return reply;
    }

    private async Task ProbeSealedActorAsync(
        string timeoutMs,
        string requestFile,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await actorClient.SendToActor(actorId, new UserSpotLateSend("late-send")).Async();
            sink.Append("late-actor-send|submitted=true");
        }
        catch (ZLinkFrameworkException failure)
        {
            sink.Append(
                $"late-actor-send|submitted=false|kind={failure.Kind}|message={failure.Message}"
            );
        }

        await Program.WaitForFileAsync(requestFile, cancellationToken);
        var timeout = TimeSpan.FromMilliseconds(int.Parse(timeoutMs, CultureInfo.InvariantCulture));
        var elapsed = Stopwatch.StartNew();
        var kind = "success";
        var message = "";
        try
        {
            await actorClient
                .RequestToActor(actorId, new UserSpotProbeReq("late-request"))
                .Timeout(timeout)
                .Async<UserSpotProbeRes>(cancellationToken);
        }
        catch (ZLinkFrameworkException failure)
        {
            kind = failure.Kind.ToString().ToLowerInvariant();
            message = failure.Message;
        }
        sink.Append(
            $"late-actor-request|kind={kind}|elapsedMs={elapsed.ElapsedMilliseconds}|message={message}"
        );
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

internal sealed class EntryRelocationSourceHostedService(
    IZLinkActorManager actors,
    IZLinkFrameworkRuntime runtime,
    TestHostEventSink sink,
    string actorId,
    int payloadBytes
) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var created = await actors
            .GetOrCreate(actorId, RelocationEntrySpot.ActorType)
            .Request(new CrossLangActorCreateReq(1, payloadBytes))
            .Timeout(TimeSpan.FromSeconds(15))
            .Async(cancellationToken);
        var status = created switch
        {
            ZLinkActorCreateResult.Created => "created",
            ZLinkActorCreateResult.Existing => "existing",
            ZLinkActorCreateResult.Rejected => "rejected",
            _ => "unknown",
        };
        sink.Append($"entry-spot-create|status={status}");
        var ownerBefore = created switch
        {
            ZLinkActorCreateResult.Created c => c.Actor.NodeRid.ToString(),
            ZLinkActorCreateResult.Existing e => e.Actor.NodeRid.ToString(),
            _ => "none",
        };
        sink.Append($"entry-spot-owner-before|node={ownerBefore}");

        // No manual PeerConnections.Connect anywhere in this mode means no
        // readiness signal to wait on before relocating -- give automatic
        // discovery (Location Store polling on both ends) time to converge,
        // retrying relocate() itself since an early attempt can observe zero
        // eligible peers yet (matches node_peer_host.js's entrySpotRelocate()
        // and Program.java's runEntryRelocationSource()).
        ZLinkFrameworkRelocationResult relocation;
        var attempt = 0;
        while (true)
        {
            await Task.Delay(TimeSpan.FromSeconds(5), cancellationToken);
            relocation = await runtime.RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(30),
                },
                cancellationToken
            );
            sink.Append(
                $"relocate-attempt|attempt={attempt}|outcome={relocation.Outcome}|reason={relocation.Reason}"
            );
            if (relocation.Outcome == ZLinkFrameworkRelocationOutcome.Relocated || attempt >= 5)
                break;
            attempt++;
        }
        sink.Append($"relocate-result|outcome={relocation.Outcome}|reason={relocation.Reason}");
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

internal sealed class EntryRelocationTargetHostedService(
    IZLinkActorClient actorClient,
    IZLinkRouteMeshRuntimeOptions runtimeOptions,
    TestHostEventSink sink,
    string actorId,
    string meshName,
    string sourceNodeRid
) : IHostedService
{
    // This node's own routing id is framework-assigned (Object-role MeshNodes
    // cannot use a fixed routing id -- see ConfigureEntryRelocation), so a
    // probe reply proves an owner transition only once it stops coming from
    // the known SOURCE node rid, not by matching a predicted id of our own.
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _ = ProbeAsync(cancellationToken);
        return Task.CompletedTask;
    }

    private async Task ProbeAsync(CancellationToken cancellationToken)
    {
        // The source starts only after this target writes its ready file.
        // Keep deterministic initial placement for its short create turn,
        // then make this descriptor eligible before the source's first
        // five-second relocation attempt.
        await Task.Delay(TimeSpan.FromSeconds(3), cancellationToken);
        runtimeOptions.Mesh(meshName).PlacementWeight = 100;
        var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(60);
        CrossLangProbeRes? lastReply = null;
        string? lastFailure = null;
        while (DateTimeOffset.UtcNow < deadline)
        {
            try
            {
                lastReply = await actorClient
                    .RequestToActor(actorId, new CrossLangProbeReq("post-relocate-probe"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<CrossLangProbeRes>(cancellationToken);
                if (lastReply.NodeRid != sourceNodeRid)
                    break;
            }
            catch (ZLinkFrameworkException failure)
            {
                // Actor may still be mid-relocation or not yet created; keep polling.
                lastFailure = $"{failure.Kind}:{failure.Message}";
            }
            await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
        }

        if (lastReply is null || lastReply.NodeRid == sourceNodeRid)
        {
            sink.Append(
                $"entry-spot-probe-timeout|last={lastReply?.NodeRid ?? "none"}"
                    + $"|failure={lastFailure ?? "none"}"
            );
            return;
        }
        sink.Append(
            $"entry-spot-probe|nodeRid={lastReply.NodeRid}|stateVersion={lastReply.StateVersion}"
                + $"|applicationStateBytes={lastReply.ApplicationStateBytes}"
        );
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

internal sealed record TestHostProfileRequest(string Value);

internal sealed record TestHostProfileReply(string Value);

internal sealed record TestHostProfileSend(string Value);

internal sealed record TestHostRouteRequest(string Value);

internal sealed record TestHostRouteReply(string Value);

internal sealed class TestHostRouteRequestHandler(TestHostEventSink sink)
    : IZLinkRouteRequestHandler<TestHostRouteRequest, TestHostRouteReply>
{
    public ValueTask<TestHostRouteReply> HandleAsync(
        TestHostRouteRequest request,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        sink.Append($"route-server|{request.Value}|{context.SourceNodeRid}");
        return ValueTask.FromResult(new TestHostRouteReply($"{request.Value}|dotnet"));
    }
}

internal sealed class RouteClientStartupRequestHostedService(
    IZLinkRouteClient client,
    TestHostEventSink sink,
    string channelName,
    string value
) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(5);
        TestHostRouteReply reply;
        while (true)
        {
            try
            {
                reply = await client
                    .RequestToNode(
                        channelName,
                        RoutingId.From("node-route"),
                        new TestHostRouteRequest(value)
                    )
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<TestHostRouteReply>(cancellationToken);
                break;
            }
            catch (ZLinkFrameworkException exception)
                when (exception.Kind == ZLinkFrameworkErrorKind.Unavailable
                    && DateTimeOffset.UtcNow < deadline
                )
            {
                await Task.Delay(TimeSpan.FromMilliseconds(25), cancellationToken);
            }
        }
        sink.Append($"route-client|{reply.Value}");
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

internal sealed record TestHostSpotRouteRequest(string Value);

internal sealed record TestHostSpotRouteReply(string Value);

internal sealed record TestHostSpotRouteFailRequest(string Value);

internal sealed record TestHostSpotRouteMissingRequest(string Value);

/// <summary>
/// Test-host-side view of the shared error wire. The snake_case table mirrors
/// the canonical C++ channel_reply_writer.cpp error_code_name(); the reflection
/// helpers exist because ZLinkFrameworkException's constructor and Origin
/// property are internal to the framework assemblies, and this harness must
/// observe/produce them without touching runtime sources.
/// </summary>
internal static class TestHostErrorWire
{
    public static string Name(ZLinkFrameworkErrorKind kind) =>
        kind switch
        {
            ZLinkFrameworkErrorKind.NotFound => "not_found",
            ZLinkFrameworkErrorKind.AlreadyExists => "already_exists",
            ZLinkFrameworkErrorKind.TypeMismatch => "type_mismatch",
            ZLinkFrameworkErrorKind.NotConfigured => "not_configured",
            ZLinkFrameworkErrorKind.Rejected => "rejected",
            ZLinkFrameworkErrorKind.Unavailable => "unavailable",
            ZLinkFrameworkErrorKind.DeadlineExceeded => "deadline_exceeded",
            ZLinkFrameworkErrorKind.ShuttingDown => "shutting_down",
            ZLinkFrameworkErrorKind.ProtocolError => "protocol_error",
            ZLinkFrameworkErrorKind.InvalidOperation => "invalid_operation",
            ZLinkFrameworkErrorKind.DataLost => "data_lost",
            _ => "internal_failure",
        };

    public static Exception CreateFrameworkException(ZLinkFrameworkErrorKind kind, string message)
    {
        var constructor = typeof(ZLinkFrameworkException)
            .GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic)
            .Single();
        var arguments = constructor
            .GetParameters()
            .Select(parameter =>
                parameter.Position switch
                {
                    0 => (object?)kind,
                    1 => message,
                    _ => null,
                }
            )
            .ToArray();
        return (Exception)constructor.Invoke(arguments);
    }

    public static string Origin(ZLinkFrameworkException exception)
    {
        var property = typeof(ZLinkFrameworkException).GetProperty(
            "Origin",
            BindingFlags.Instance | BindingFlags.NonPublic
        );
        return property?.GetValue(exception)?.ToString()?.ToLowerInvariant() ?? "unspecified";
    }
}

internal sealed class TestHostSpotRouteRequestHandler(TestHostEventSink sink)
    : IZLinkRouteRequestHandler<TestHostSpotRouteRequest, TestHostSpotRouteReply>
{
    public ValueTask<TestHostSpotRouteReply> HandleAsync(
        TestHostSpotRouteRequest request,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        sink.Append($"spot-route-server|{request.Value}|{context.SourceNodeRid}");
        return ValueTask.FromResult(new TestHostSpotRouteReply($"{request.Value}|dotnet"));
    }
}

internal sealed class TestHostSpotRouteFailRequestHandler
    : IZLinkRouteRequestHandler<TestHostSpotRouteFailRequest, TestHostSpotRouteReply>
{
    public ValueTask<TestHostSpotRouteReply> HandleAsync(
        TestHostSpotRouteFailRequest request,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        _ = context;
        cancellationToken.ThrowIfCancellationRequested();
        // Application-origin failure with a typed kind: the wire must preserve
        // "rejected" and must NOT carry the zlink.origin=framework marker.
        throw TestHostErrorWire.CreateFrameworkException(
            ZLinkFrameworkErrorKind.Rejected,
            "application spot route failure"
        );
    }
}

/// <summary>
/// Runs the common cross-language spot route scenario as the .NET client:
/// (a) request/reply round trip, (b) framework error (missing handler),
/// (c) application handler failure. Records observed wire kind/origin so the
/// runner can assert them per host language.
/// </summary>
internal sealed class SpotRouteClientScenarioHostedService(
    IZLinkRouteClient client,
    TestHostEventSink sink,
    string channelName,
    string peerRid,
    string value
) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var target = RoutingId.From(peerRid);
        var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(15);
        TestHostSpotRouteReply reply;
        while (true)
        {
            try
            {
                reply = await client
                    .RequestToNode(channelName, target, new TestHostSpotRouteRequest(value))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<TestHostSpotRouteReply>(cancellationToken);
                break;
            }
            catch (ZLinkFrameworkException exception)
                when (exception.Kind
                        is ZLinkFrameworkErrorKind.Unavailable
                            or ZLinkFrameworkErrorKind.DeadlineExceeded
                    && DateTimeOffset.UtcNow < deadline
                )
            {
                await Task.Delay(TimeSpan.FromMilliseconds(50), cancellationToken);
            }
            catch (ZLinkFrameworkException exception)
            {
                // Terminal (a)-failure: recorded so the runner can pin
                // known cross-language divergences.
                sink.Append(
                    $"spot-route-error|kind={TestHostErrorWire.Name(exception.Kind)}|origin={TestHostErrorWire.Origin(exception)}"
                );
                return;
            }
        }
        sink.Append($"spot-route-reply|{reply.Value}");

        await RecordFailureAsync(
            "spot-route-missing",
            new TestHostSpotRouteMissingRequest(value),
            cancellationToken
        );
        await RecordFailureAsync(
            "spot-route-app-error",
            new TestHostSpotRouteFailRequest(value),
            cancellationToken
        );
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private async Task RecordFailureAsync<TRequest>(
        string marker,
        TRequest request,
        CancellationToken cancellationToken
    )
    {
        try
        {
            _ = await client
                .RequestToNode(channelName, RoutingId.From(peerRid), request)
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<TestHostSpotRouteReply>(cancellationToken);
            sink.Append($"{marker}|unexpected-success");
        }
        catch (ZLinkFrameworkException exception)
        {
            sink.Append(
                $"{marker}|kind={TestHostErrorWire.Name(exception.Kind)}|origin={TestHostErrorWire.Origin(exception)}"
            );
        }
    }
}

internal sealed class TestHostProfileRequestHandler
    : IZLinkRequestHandler<TestHostProfileRequest, TestHostProfileReply>
{
    public ValueTask<TestHostProfileReply> HandleAsync(
        TestHostProfileRequest request,
        IZLinkMessageContext context,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var metadata = context.Metadata.Find("tenant-id");
        return ValueTask.FromResult(
            new TestHostProfileReply(
                metadata is null ? request.Value : request.Value + ":metadata=" + metadata
            )
        );
    }
}

internal sealed class TestHostProfileSendHandler(TestHostEventSink sink)
    : IZLinkSendHandler<TestHostProfileSend>
{
    public ValueTask HandleAsync(
        TestHostProfileSend message,
        IZLinkMessageContext context,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        sink.Append($"channel-server-send|{message.Value}");
        if (context.Metadata.Find("tenant-id") is { } metadata)
            sink.Append($"channel-server-metadata|{metadata}");
        return ValueTask.CompletedTask;
    }
}

internal sealed record TestHostPublishedEvent(string Value);

[ZLinkHandlerGroup("testhost-channel-events")]
internal sealed class ChannelSubscriptionEventHandler(TestHostEventSink sink)
    : IZLinkFanoutHandler<TestHostPublishedEvent>
{
    public ValueTask HandleAsync(
        TestHostPublishedEvent @event,
        ZLinkPublishMessageContext context,
        CancellationToken cancellationToken
    )
    {
        _ = cancellationToken;
        sink.Append($"profile.changed:{@event.Value}");
        return ValueTask.CompletedTask;
    }
}

internal sealed class TestHostRawStreamRecorder(TestHostEventSink sink)
{
    public void RecordConnected(IZLinkSessionContext context)
    {
        sink.Append(
            $"connected|{context.SessionId}|{context.RoutingId?.ToHex() ?? "<null>"}|{context.LocalAddr ?? "<null>"}|{context.RemoteAddr ?? "<null>"}"
        );
    }

    public void RecordPayload(string payload)
    {
        sink.Append($"raw|{payload}");
    }

    public void RecordError(ZLinkStreamError error)
    {
        sink.Append($"error|{error.Error}");
    }

    public void RecordDisconnected(IZLinkSessionContext context)
    {
        sink.Append($"disconnected|{context.SessionId}");
    }
}

internal sealed class StreamClientStartupRequestHostedService(
    TestHostEventSink sink,
    string endpoint,
    string value
) : IHostedService
{
    private IZlinkStreamConnector? _connector;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri(endpoint),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                RequestTimeout = TimeSpan.FromSeconds(5),
            }
        );
        _ = _connector.OnDisconnected(
            (disconnected, _) =>
            {
                sink.Append($"stream-disconnected|{disconnected.CloseReason}");
                return ValueTask.CompletedTask;
            }
        );
        await _connector.Connect.Async(cancellationToken);
        var pending = _connector
            .Request(
                new ZlinkStreamEncodedPayload(
                    ZlinkStreamCodec.Json,
                    Encoding.UTF8.GetBytes($"\"{value}\"")
                )
            )
            .PacketName("RawPing")
            .Compress()
            .Timeout(TimeSpan.FromSeconds(5))
            .Async(cancellationToken);
        var reply = await pending;
        sink.Append($"stream-client|{Encoding.UTF8.GetString(reply.Payload.Span)}");
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_connector is not null)
            await _connector.DisposeAsync();
    }
}

internal sealed class TestHostRawStreamSession(
    TestHostRawStreamRecorder recorder,
    IZLinkSessionContext context
) : IZLinkSession
{
    public IZLinkSessionContext Context { get; } = context;

    public ValueTask OnConnectedAsync(CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        recorder.RecordConnected(Context);
        return ValueTask.CompletedTask;
    }

    public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        recorder.RecordDisconnected(Context);
        return ValueTask.CompletedTask;
    }

    public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        recorder.RecordError(error);
        return ValueTask.CompletedTask;
    }

    public async ValueTask OnDispatchAsync(
        ZLinkSessionDispatchContext dispatch,
        ZLinkMessage payload,
        CancellationToken cancellationToken
    )
    {
        _ = cancellationToken;
        _ = dispatch;
        recorder.RecordPayload(payload.Decode<string>());
        await Context.Client.Reply("pong").Compress().Async();
    }
}
