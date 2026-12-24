using System.Collections.Concurrent;
using System.Text.Json;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Relocation flow §4.2-§4.4 and §9 on the receiving side. No current source captures a publish,
/// so these tests add wire records to a real relocation between two hosts.
/// </summary>
public sealed class SpotPublishRelocationTests
{
    private const string Mesh = RelocationBehaviorHost.MeshName;
    private const string Topic = "steps";
    private const string SpotType = "publish-relocation";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    public enum SpotKind
    {
        SpotWide,
        PerActor,
        Instance,
    }

    public enum UnreplayableRecord
    {
        NodeSend,
        ActorSend,
        SendReady,
        BrokenMultipart,
    }

    public enum UnhandledPublish
    {
        OtherChannel,
        OtherTopic,
        OtherPacket,
        UnreadableBody,
    }

    [Theory]
    [InlineData(SpotKind.SpotWide)]
    [InlineData(SpotKind.PerActor)]
    [InlineData(SpotKind.Instance)]
    public async Task Saved_publish_runs_once_between_its_neighbors(SpotKind kind)
    {
        await using var move = new Move(kind);
        await move.StartAsync(prepare =>
            [move.Send(prepare, "A", 1), Publish("P", multipart: true), move.Send(prepare, "B", 2)]
        );
        move.Transport.ReleaseCutoverSend.SetResult();

        await move.CompleteAsync();
        Assert.Equal(Expected(kind, "A", "P", "B"), move.Steps.Values);
    }

    [Theory]
    [InlineData(SpotKind.SpotWide)]
    [InlineData(SpotKind.PerActor)]
    [InlineData(SpotKind.Instance)]
    public async Task Relayed_publish_runs_once_after_the_saved_work(SpotKind kind)
    {
        await using var move = new Move(kind);
        await move.StartAsync(prepare =>
            [move.Send(prepare, "A", 1), Publish("P", multipart: true)]
        );
        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);
        var prepare = move.Transport.CapturedPrepare;
        await move.Transport.SendBoundaryRecordBeforeCutoverAsync(
            move.Send(prepare, "B", 2),
            Publish("Q", multipart: false),
            move.Send(prepare, "C", 3)
        );
        move.Transport.ReleaseCutoverSend.SetResult();

        await move.CompleteAsync();
        Assert.Equal(Expected(kind, "A", "P", "B", "Q", "C"), move.Steps.Values);
    }

    [Theory]
    [InlineData(SpotKind.SpotWide, UnreplayableRecord.NodeSend)]
    [InlineData(SpotKind.SpotWide, UnreplayableRecord.ActorSend)]
    [InlineData(SpotKind.SpotWide, UnreplayableRecord.SendReady)]
    [InlineData(SpotKind.SpotWide, UnreplayableRecord.BrokenMultipart)]
    [InlineData(SpotKind.PerActor, UnreplayableRecord.SendReady)]
    [InlineData(SpotKind.PerActor, UnreplayableRecord.BrokenMultipart)]
    [InlineData(SpotKind.Instance, UnreplayableRecord.SendReady)]
    [InlineData(SpotKind.Instance, UnreplayableRecord.BrokenMultipart)]
    public async Task Unreplayable_saved_record_is_refused_before_the_commit(
        SpotKind kind,
        UnreplayableRecord record
    )
    {
        await using var move = new Move(kind) { HoldPrepare = true };
        await move.StartAsync(prepare => [move.Send(prepare, "A", 1), Unreplayable(record)]);
        await move.Transport.PrepareCallStarted.Task.WaitAsync(Limit);
        await move.SendThroughTargetAsync("held");
        move.Transport.ReleaseCutoverSend.SetResult();
        move.Transport.ReleasePrepareCall.SetResult();

        await move.AssertSourceKeepsTheSpotAsync();
        var failure = Assert.IsType<ZLinkFrameworkException>(
            await move.Transport.PrepareFailure.Task.WaitAsync(Limit)
        );
        Assert.True(failure.FrameworkFailureCode > 0);
        Assert.False(move.Transport.CutoverSendStarted.Task.IsCompleted);
        await move.Steps.WaitForAsync(1);
        Assert.Equal(["source:held"], move.Steps.Values);
    }

    [Theory]
    [InlineData(SpotKind.SpotWide, UnreplayableRecord.ActorSend)]
    [InlineData(SpotKind.SpotWide, UnreplayableRecord.SendReady)]
    [InlineData(SpotKind.SpotWide, UnreplayableRecord.BrokenMultipart)]
    [InlineData(SpotKind.PerActor, UnreplayableRecord.SendReady)]
    [InlineData(SpotKind.Instance, UnreplayableRecord.SendReady)]
    public async Task Unreplayable_relayed_record_prevents_the_commit(
        SpotKind kind,
        UnreplayableRecord record
    )
    {
        await using var move = new Move(kind);
        await move.StartAsync(prepare => [move.Send(prepare, "A", 1)]);
        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);
        await move.Transport.SendBoundaryRecordBeforeCutoverAsync(
            move.Send(move.Transport.CapturedPrepare, "B", 2),
            Unreplayable(record)
        );
        move.Transport.ReleaseCutoverSend.SetResult();

        Assert.IsType<InvalidDataException>(
            await move.Transport.TargetCutoverFailure.Task.WaitAsync(Limit)
        );
        // A retransmitted cutover (§4.4) is refused as well.
        await Assert.ThrowsAsync<InvalidDataException>(() =>
            move.Transport.DeliverCapturedCutoverAsync().AsTask()
        );
        await move.AssertTargetStaysClosedAsync();
        Assert.Empty(move.Steps.Values);

        if (kind != SpotKind.Instance)
            await move.SendThroughTargetAsync("held");
        move.SourceClock.Advance(Move.Deadline);
        await move.AssertSourceKeepsTheSpotAsync();
        string[] held = kind == SpotKind.Instance ? [] : ["source:held"];
        await move.Steps.WaitForAsync(held.Length);
        Assert.Equal(held, move.Steps.Values);
    }

    [Fact]
    public async Task Refused_target_ends_when_the_Store_answers_again()
    {
        await using var move = new Move(SpotKind.SpotWide);
        await move.StartAsync(prepare => [move.Send(prepare, "A", 1)]);
        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);
        await move.Transport.SendBoundaryRecordBeforeCutoverAsync(
            Unreplayable(UnreplayableRecord.SendReady)
        );
        move.Transport.ReleaseCutoverSend.SetResult();
        Assert.IsType<InvalidDataException>(
            await move.Transport.TargetCutoverFailure.Task.WaitAsync(Limit)
        );
        var failures = 2;
        move.TargetStore.Intercept = (call, invoke) =>
            call.Name == nameof(IZLinkLocationRepository.AbortAggregateAsync)
            && Interlocked.Decrement(ref failures) >= 0
                ? SpotRelocationSettlementTests.Fail<ZLinkAggregateAbortResult>()
                : invoke();
        move.SourceClock.Advance(Move.Deadline);

        await move.AssertSourceKeepsTheSpotAsync();
        Assert.True(failures < 0, $"{failures} Store failures were not used.");
        Assert.Empty(move.Steps.Values);
    }

    [Theory]
    [InlineData(UnhandledPublish.OtherChannel)]
    [InlineData(UnhandledPublish.OtherTopic)]
    [InlineData(UnhandledPublish.OtherPacket)]
    [InlineData(UnhandledPublish.UnreadableBody)]
    public async Task Publish_that_no_handler_can_run_ends_as_a_received_publish_does(
        UnhandledPublish publish
    )
    {
        await using var move = new Move(SpotKind.SpotWide);
        var record = publish switch
        {
            UnhandledPublish.OtherChannel => Publish("P", multipart: true, channel: "other"),
            UnhandledPublish.OtherTopic => Publish("P", multipart: true, topic: "other"),
            UnhandledPublish.OtherPacket => Publish(new Step("P"), Mesh, Topic),
            _ => Publish(new UnreadableStep([1]), Mesh, Topic),
        };
        await move.StartAsync(prepare =>
            [move.Send(prepare, "A", 1), record, move.Send(prepare, "B", 2)]
        );
        move.Transport.ReleaseCutoverSend.SetResult();
        await move.CompleteAsync();

        Assert.Equal(["target:A", "target:B"], move.Steps.Values);
        var reports = publish == UnhandledPublish.UnreadableBody ? 1 : 0;
        Assert.Equal(reports, move.TargetErrors.OfType<JsonException>().Count());

        // The same publish from the mesh ends in the same way.
        var publisher = move.Target.Services.GetRequiredService<IZLinkSpotPublisherClient>();
        if (publish == UnhandledPublish.OtherTopic)
            await publisher.Publish(Mesh, "other", new PublishedStep("P")).Async();
        else if (publish == UnhandledPublish.OtherPacket)
            await publisher.Publish(Mesh, Topic, new Step("P")).Async();
        else if (publish == UnhandledPublish.UnreadableBody)
            await publisher.Publish(Mesh, Topic, new UnreadableStep([1])).Async();
        await publisher.Publish(Mesh, Topic, new PublishedStep("last")).Async();
        await move.Steps.WaitForAsync(3);
        Assert.Equal(["target:A", "target:B", $"target:last@{Mesh}/{Topic}"], move.Steps.Values);
        Assert.Equal(2 * reports, move.TargetErrors.OfType<JsonException>().Count());
    }

    // An Instance Spot cannot register a subscription, so its publish has no handler.
    private static string[] Expected(SpotKind kind, params string[] steps) =>
        steps
            .Where(step => kind != SpotKind.Instance || step is not ("P" or "Q"))
            .Select(step =>
                step is "P" or "Q"
                    ? $"target:{step}@{Mesh}/{Topic}[tenant=blue][trace=42]"
                    : $"target:{step}"
            )
            .ToArray();

    private static Pb.MetadataFrame? PublishMetadata() =>
        ZLinkMeshMetadataCodec.CreateWireMetadata(
            new Dictionary<string, string> { ["tenant"] = "blue", ["trace"] = "42" }
        );

    private static ZLinkServiceWireCodec.FrozenRecord Publish(
        string value,
        bool multipart,
        string channel = Mesh,
        string topic = Topic
    ) =>
        multipart
            ? Publish(new PublishedStep(value), channel, topic)
            : Frozen(
                new()
                {
                    Case7 = new()
                    {
                        ChannelName = channel,
                        Topic = topic,
                        PayloadDescriptor = JsonDescriptor("published-step"),
                    },
                },
                Json(value),
                metadata: PublishMetadata()
            );

    private static ZLinkServiceWireCodec.FrozenRecord Publish<T>(
        T message,
        string channel,
        string topic
    )
    {
        var parts = ZLinkSpotPublishEnvelope.EncodeParts(
            channel,
            ZLinkMessageNameResolver.ResolveFromMessage(message),
            topic,
            message
        );
        try
        {
            return Frozen(
                new()
                {
                    Case7 = new()
                    {
                        ChannelName = channel,
                        Topic = topic,
                        PayloadDescriptor = ZLinkServiceWireCodec.FrameworkMultipartDescriptor(),
                    },
                },
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(parts),
                metadata: PublishMetadata()
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    internal static ZLinkServiceWireCodec.FrozenRecord Unreplayable(UnreplayableRecord record) =>
        record switch
        {
            UnreplayableRecord.NodeSend => Frozen(
                new() { Case1 = new() { PayloadDescriptor = JsonDescriptor("step") } },
                Json("X")
            ),
            UnreplayableRecord.ActorSend => Frozen(
                new()
                {
                    Case9 = new()
                    {
                        TargetActor = new()
                        {
                            ActorId = "actor",
                            ActorObjectGeneration = 1,
                            TargetNodeRid = ByteString.CopyFromUtf8("node"),
                            TargetNodeGeneration = 1,
                            ExpectedAuthorityOwnerGeneration = 1,
                            ExpectedOwnerLeaseGeneration = 1,
                        },
                        PayloadDescriptor = JsonDescriptor("step"),
                    },
                },
                Json("X"),
                operation: 9
            ),
            UnreplayableRecord.SendReady => Frozen(
                new()
                {
                    Case12 = new()
                    {
                        Destination = new()
                        {
                            Case1 = new() { TargetNodeRid = ByteString.CopyFromUtf8("node") },
                        },
                    },
                },
                payload: null
            ),
            _ => Frozen(
                new()
                {
                    Case7 = new()
                    {
                        ChannelName = Mesh,
                        Topic = Topic,
                        PayloadDescriptor = ZLinkServiceWireCodec.FrameworkMultipartDescriptor(),
                    },
                },
                [1, 2, 3]
            ),
        };

    private static ZLinkServiceWireCodec.FrozenRecord Frozen(
        Pb.FrozenRecordBody body,
        byte[]? payload,
        ulong operation = 0,
        Pb.MetadataFrame? metadata = null
    )
    {
        var head = new Pb.FrozenRecord
        {
            Source = new()
            {
                Case1 = new()
                {
                    SourceNodeRid = ByteString.CopyFromUtf8("caller"),
                    SourceNodeGeneration = 1,
                    SourceOwnerId = "caller-owner",
                    SourceOwnerLeaseGeneration = 1,
                },
            },
            OperationId = operation == 0 ? null : new() { High = 1, Low = operation },
            Metadata = metadata,
            Body = body,
        };
        Assert.Null(ServiceWireValidator.Validate(head));
        return payload is null ? new(head, null) : new(head, payload);
    }

    private static Pb.PayloadDescriptor JsonDescriptor(string packetName) =>
        new() { PacketName = packetName, ContentType = "application/json" };

    private static byte[] Json(string value) =>
        System.Text.Encoding.UTF8.GetBytes($$"""{"value":"{{value}}"}""");

    /// <summary>One relocation of one Spot from a source host to a target host.</summary>
    private sealed class Move(SpotKind kind) : IAsyncDisposable
    {
        private readonly string _spotId = $"publish-{Guid.NewGuid():N}";
        private readonly RelocationBehaviorTrace _trace = new();
        private readonly ZLinkInMemoryProviderLocationStore _store = new();
        private readonly SynchronizedRelocationStore _roots = new();
        private RelocationBehaviorHost? _source;
        private RelocationBehaviorHost? _target;
        private ZLinkAuthoritySnapshot? _initial;
        private Task<ZLinkFrameworkRelocationResult>? _relocation;

        internal static readonly TimeSpan Deadline = TimeSpan.FromSeconds(60);

        internal SpotRelocationSettlementTests.AdvancingClock SourceClock { get; } = new();
        internal SpotRelocationSettlementTests.AuthorityStoreProxy TargetStore { get; } =
            SpotRelocationSettlementTests.AuthorityStoreProxy.Create();
        internal bool HoldPrepare { get; init; }
        internal StepLog Steps { get; } = new();
        internal ConcurrentQueue<Exception> TargetErrors { get; } = new();
        internal CanonicalRelocationTransportProbe Transport { get; private set; } = null!;
        internal RelocationBehaviorHost Target => _target!;

        internal async Task StartAsync(
            Func<
                ZLinkServiceWireCodec.RelocationPrepareRecord,
                IReadOnlyList<ZLinkServiceWireCodec.FrozenRecord>
            > savedWork
        )
        {
            Transport = new(_trace, holdTargetReady: true)
            {
                AdditionalSavedWork = prepare =>
                    savedWork(prepare).Select(static record => (1UL, record)).ToArray(),
            };
            Transport.ReleaseTargetReadySend.SetResult();
            if (!HoldPrepare)
                Transport.ReleasePrepareCall.SetResult();
            _source = await StartHostAsync("source");
            if (kind != SpotKind.Instance)
                await _source
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(_spotId, SpotType)
                    .InMesh(Mesh)
                    .Request(ZLinkMessage.Empty)
                    .Timeout(Limit)
                    .Async();
            Assert.Equal("source", await RequestOwnerAsync(_source));
            _initial = await ReadAuthorityAsync();
            _target = await StartHostAsync("target");
            _target.Runtime.ErrorSink.UnhandledCallbackException += TargetErrors.Enqueue;
            await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(
                _source,
                _target
            );
            _relocation = _source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = Deadline,
                    }
                )
                .AsTask();
        }

        // The request enters the Spot queue behind the whole backlog.
        internal async Task CompleteAsync()
        {
            Assert.Null(await Transport.TargetCutoverFailure.Task.WaitAsync(Limit));
            Assert.Equal(
                ZLinkFrameworkRelocationOutcome.Relocated,
                (await _relocation!.WaitAsync(Limit)).Outcome
            );
            Assert.Equal("target", await RequestOwnerAsync(Target));
        }

        internal async Task AssertSourceKeepsTheSpotAsync()
        {
            Assert.Equal(
                ZLinkFrameworkRelocationOutcome.Blocked,
                (await _relocation!.WaitAsync(Limit)).Outcome
            );
            Assert.Null((await AssertSourceOwnsTheSpotAsync()).Relocation);
            Assert.Equal("source", await RequestOwnerAsync(_source!));
            var stages = Target.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
            var started = System.Diagnostics.Stopwatch.StartNew();
            while (stages.ActiveStageCount != 0 && started.Elapsed < Limit)
                await Task.Delay(10);
            Assert.Equal(0, stages.ActiveStageCount);
        }

        internal async Task AssertTargetStaysClosedAsync()
        {
            await AssertSourceOwnsTheSpotAsync();
            var stage = Assert.Single(
                Target.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>().ActiveStages
            );
            Assert.Equal(0, Volatile.Read(ref stage.AuthorityPublished));
            Assert.Equal(0, Volatile.Read(ref stage.AdmissionOpened));
        }

        private async Task<ZLinkAuthoritySnapshot> AssertSourceOwnsTheSpotAsync()
        {
            var current = await ReadAuthorityAsync();
            Assert.Equal(_initial!.OwnerId, current.OwnerId);
            Assert.Equal(_initial.AuthorityOwnerGeneration, current.AuthorityOwnerGeneration);
            return current;
        }

        // The source host admits no application call of its own while it relocates.
        internal async Task SendThroughTargetAsync(string value)
        {
            var call = Target
                .Services.GetRequiredService<IZLinkSpotClient>()
                .SendToSpot(_spotId, new Step(value));
            await (
                kind == SpotKind.Instance ? call.InstanceSpot(SpotType).InMesh(Mesh) : call
            ).Async();
        }

        internal ZLinkServiceWireCodec.FrozenRecord Send(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            string value,
            ulong operation
        )
        {
            var generation = prepare.Object.ObjectGeneration;
            var node = ByteString.CopyFrom(prepare.SourceNodeRid.ToBytes());
            return kind == SpotKind.Instance
                ? Frozen(
                    new()
                    {
                        Case14 = new()
                        {
                            Route = new()
                            {
                                Case1 = new()
                                {
                                    TargetNodeRid = node,
                                    TargetNodeGeneration = prepare.SourceNodeGeneration,
                                    TargetSpotId = _spotId,
                                    Authority = new()
                                    {
                                        ObjectGeneration = generation,
                                        OwnerId = "owner",
                                        AuthorityOwnerGeneration = 1,
                                        LeaseGeneration = 1,
                                        StoreVersion = "version",
                                    },
                                    InstanceIntent = true,
                                },
                            },
                            SourceNodeGeneration = 1,
                            OperationKind = Pb.InstanceOperationKind.Send,
                            PayloadDescriptor = JsonDescriptor("step"),
                        },
                    },
                    Json(value)
                )
                : Frozen(
                    new()
                    {
                        Case5 = new()
                        {
                            TargetSpot = new()
                            {
                                SpotId = _spotId,
                                SpotObjectGeneration = generation,
                                TargetNodeRid = node,
                                TargetNodeGeneration = prepare.SourceNodeGeneration,
                                ExpectedAuthorityOwnerGeneration = 1,
                                ExpectedOwnerLeaseGeneration = 1,
                            },
                            PayloadDescriptor = JsonDescriptor("step"),
                        },
                    },
                    Json(value),
                    operation
                );
        }

        public async ValueTask DisposeAsync()
        {
            Transport?.ReleasePrepareCall.TrySetResult();
            Transport?.ReleaseCutoverSend.TrySetResult();
            if (_relocation is { IsCompleted: false })
                await _source!
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .ShutdownAsync(TimeSpan.FromMilliseconds(100));
            if (_relocation is not null)
                await ((Task)_relocation.WaitAsync(Limit)).ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                        | ConfigureAwaitOptions.ContinueOnCapturedContext
                );
            if (_target is not null)
                await _target.DisposeAsync();
            if (_source is not null)
                await _source.DisposeAsync();
        }

        private async Task<string> RequestOwnerAsync(RelocationBehaviorHost host)
        {
            var call = host
                .Services.GetRequiredService<IZLinkSpotClient>()
                .RequestToSpot(_spotId, new StepOwnerQuery())
                .Timeout(Limit);
            return await (
                kind == SpotKind.Instance ? call.InstanceSpot(SpotType).InMesh(Mesh) : call
            ).Async<string>();
        }

        private async Task<ZLinkAuthoritySnapshot> ReadAuthorityAsync() =>
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await new ZLinkProviderLocationRepository(_store).ReadAuthorityAsync(
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(_spotId)
                    )
                )
                .Snapshot;

        private Task<RelocationBehaviorHost> StartHostAsync(string node) =>
            RelocationBehaviorHost.StartAsync(
                node,
                _trace,
                _store,
                _roots,
                registerTargetSpot: false,
                timeProvider: node == "source" ? SourceClock : null,
                locationTimeProvider: node == "source" ? TimeProvider.System : null,
                canonicalTransportProbe: Transport,
                configureServices: services => services.AddSingleton(Steps),
                beforeStart: services =>
                {
                    if (node == "target")
                        TargetStore.Install(
                            services,
                            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(_spotId)
                        );
                },
                configureObjects: (mesh, objects) =>
                {
                    mesh.Channel(Mesh).Server();
                    if (kind == SpotKind.Instance)
                        objects.AddInstanceSpotFactory<StepInstanceSpot>(
                            SpotType,
                            static factory => factory.RecreateOnRelocation()
                        );
                    else
                        objects.AddSpotFactory<StepSpot>(
                            SpotType,
                            factory =>
                                factory
                                    .ExecutionMode(
                                        kind == SpotKind.PerActor
                                            ? ZLinkUserSpotExecutionMode.PerActor
                                            : ZLinkUserSpotExecutionMode.SpotWide
                                    )
                                    .RecreateOnRelocation()
                        );
                }
            );
    }

    private sealed class StepLog
    {
        private readonly ConcurrentQueue<string> _values = new();

        internal IReadOnlyList<string> Values => _values.ToArray();

        internal void Add(string value) => _values.Enqueue(value);

        internal async Task WaitForAsync(int count)
        {
            var started = System.Diagnostics.Stopwatch.StartNew();
            while (_values.Count < count && started.Elapsed < Limit)
                await Task.Delay(10);
        }
    }

    [ZLinkPacket("step")]
    private sealed record Step(string Value);

    [ZLinkPacket("published-step")]
    private sealed record PublishedStep(string Value);

    // The packet name selects the PublishedStep handler and its codec cannot read this body.
    [ZLinkPacket("published-step")]
    private sealed record UnreadableStep(int[] Value);

    [ZLinkPacket("step-owner")]
    private sealed record StepOwnerQuery;

    private sealed class StepSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<StepHandler<StepSpot>>();
            Context.Handlers.AddPacket<StepOwnerHandler<StepSpot>>();
            Context.Handlers.AddSubscribe<StepPublishHandler>(Mesh, Topic);
        }

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());
    }

    private sealed class StepInstanceSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<StepHandler<StepInstanceSpot>>();
            Context.Handlers.AddPacket<StepOwnerHandler<StepInstanceSpot>>();
        }
    }

    private sealed class StepHandler<TSpot>(StepLog steps, BehaviorNode node)
        : IZLinkSpotPacketHandler<TSpot, Step>
        where TSpot : class
    {
        public ValueTask HandleAsync(
            TSpot spot,
            IZLinkMessageContext context,
            Step message,
            CancellationToken cancellationToken
        )
        {
            steps.Add($"{node.Name}:{message.Value}");
            return ValueTask.CompletedTask;
        }
    }

    private sealed class StepOwnerHandler<TSpot>(BehaviorNode node)
        : IZLinkSpotRequestHandler<TSpot, StepOwnerQuery, string>
        where TSpot : class
    {
        public ValueTask<string> HandleAsync(
            TSpot spot,
            IZLinkMessageContext context,
            StepOwnerQuery request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(node.Name);
    }

    private sealed class StepPublishHandler(StepLog steps, BehaviorNode node)
        : IZLinkSpotSubscriptionHandler<StepSpot, PublishedStep>
    {
        public ValueTask HandleAsync(
            StepSpot spot,
            PublishedStep message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            var metadata = string.Concat(
                context
                    .Metadata.Values.OrderBy(static pair => pair.Key, StringComparer.Ordinal)
                    .Select(static pair => $"[{pair.Key}={pair.Value}]")
            );
            steps.Add(
                $"{node.Name}:{message.Value}@{context.ChannelName}/{context.Topic}{metadata}"
            );
            return ValueTask.CompletedTask;
        }
    }
}
