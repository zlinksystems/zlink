using System.Diagnostics;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed class CanonicalActorJoinWireAdmissionNegativeTests
{
    [Fact]
    public async Task Canonical_entry_join_admits_the_live_descriptor_fence()
    {
        await using var fixture = await WireAdmissionFixture.CreateAsync();
        var request = await fixture.CreateEntryRequestAsync();
        var reply = await fixture.Runtime.AdmitCanonicalActorJoinAsync(
            request.TargetSpotId,
            request,
            payload: null
        );
        Assert.True(reply.Accepted);
    }

    [Fact]
    public async Task Canonical_entry_join_rejects_a_stale_descriptor_lease()
    {
        await using var fixture = await WireAdmissionFixture.CreateAsync();
        var request = await fixture.CreateEntryRequestAsync();
        var stale = request with
        {
            TargetOwnerLeaseGeneration = request.TargetOwnerLeaseGeneration + 1,
        };
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            fixture
                .Runtime.AdmitCanonicalActorJoinAsync(stale.TargetSpotId, stale, payload: null)
                .AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, error.Kind);
    }

    [Fact]
    public async Task Canonical_actor_join_unavailable_preserves_public_error_kind()
    {
        await using var fixture = await WireAdmissionFixture.CreateAsync(onJoin: () =>
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Actor admission unavailable."
            )
        );
        var reply = await fixture.SendAsync(fixture.CreateRequest());
        AssertTerminal(
            reply,
            RequestResult.InternalError,
            Pb.FrameworkErrorCode.RouteNotConnected,
            ZLinkFrameworkErrorKind.Unavailable
        );
    }

    [Theory]
    [InlineData(ActorFenceMismatch.ObjectGeneration)]
    [InlineData(ActorFenceMismatch.NodeRid)]
    [InlineData(ActorFenceMismatch.NodeGeneration)]
    public async Task Canonical_actor_join_authority_fence_mismatch_returns_invalid_operation(
        ActorFenceMismatch mismatch
    )
    {
        await using var fixture = await WireAdmissionFixture.CreateAsync(mismatch);
        var request = fixture.CreateRequest();
        if (mismatch == ActorFenceMismatch.ObjectGeneration)
            request = request with
            {
                Actor = request.Actor with
                {
                    ObjectGeneration = checked(request.Actor.ObjectGeneration + 1),
                },
            };

        var reply = await fixture.SendAsync(request);

        AssertTerminal(reply, RequestResult.InvalidState, Pb.FrameworkErrorCode.Unspecified);
    }

    [Fact]
    public async Task Canonical_actor_join_store_resolved_type_mismatch_returns_type_mismatch()
    {
        await using var fixture = await WireAdmissionFixture.CreateAsync();
        var state = fixture.Runtime.GetOrCreateActorState(WireAdmissionFixture.ActorId);
        var operation = await state.GetOrStartActorCreationAsync(
            "other-actor-type",
            failIfExists: false,
            () => Task.FromResult<IZLinkActor>(new TestActor(WireAdmissionFixture.ActorId)),
            CancellationToken.None
        );
        _ = await operation.Task;

        var reply = await fixture.SendAsync(fixture.CreateRequest());

        AssertTerminal(reply, RequestResult.Conflict, Pb.FrameworkErrorCode.SpotTypeMismatch);
    }

    [Fact]
    public async Task Canonical_actor_join_malformed_body_returns_protocol_error()
    {
        await using var fixture = await WireAdmissionFixture.CreateAsync();
        var request = fixture.CreateRequest();
        var malformed = Pb.ServiceRecord.Parser.ParseFrom(
            ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(request)
        );
        malformed.ActorJoin.Actor.ActorObjectGeneration = 0;
        var bytes = malformed.ToByteArray();
        using (var frame = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, bytes))
            Assert.Null(ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin([frame], "mesh"));

        var reply = await fixture.SendAsync(request, bytes);

        AssertTerminal(
            reply,
            RequestResult.ProtocolError,
            Pb.FrameworkErrorCode.RequestProtocolError
        );
    }

    [Theory]
    [InlineData((byte)17)]
    [InlineData((byte)19)]
    [InlineData((byte)22)]
    [InlineData((byte)25)]
    [InlineData((byte)28)]
    public async Task Decode_failure_request_returns_protocol_terminal(byte command)
    {
        await using var fixture = await WireAdmissionFixture.CreateAsync();
        var request = fixture.CreateRequest();
        var correlation = request.Correlation;
        Pb.ServiceRecord invalid = (WireCommand)command switch
        {
            WireCommand.NodeRequest => new() { NodeRequest = new() { Correlation = correlation } },
            WireCommand.ChannelRequest => new()
            {
                ChannelRequest = new() { Correlation = correlation },
            },
            WireCommand.SpotRequest => new() { SpotRequest = new() { Correlation = correlation } },
            WireCommand.ActorRequest => new()
            {
                ActorRequest = new() { Correlation = correlation },
            },
            WireCommand.ActorJoin => new() { ActorJoin = new() { Correlation = correlation } },
            _ => throw new ArgumentOutOfRangeException(nameof(command)),
        };

        var reply = await fixture.SendAsync(request, invalid.ToByteArray());
        AssertTerminal(
            reply,
            RequestResult.ProtocolError,
            Pb.FrameworkErrorCode.RequestProtocolError
        );
    }

    [Fact]
    public async Task Decode_failure_truncated_correlation_drops_and_one_way_has_no_reply()
    {
        await using var fixture = await WireAdmissionFixture.CreateAsync();
        var request = fixture.CreateRequest();
        var correlatedInvalid = new Pb.ServiceRecord
        {
            ChannelRequest = new() { Correlation = request.Correlation },
        }.ToByteArray();

        await fixture.AssertDiscardedAsync(correlatedInvalid[..^1], correlatedInvalid);
        await fixture.AssertOneWayDiscardedAsync(correlatedInvalid);
        AssertTerminal(
            await fixture.SendAsync(request, correlatedInvalid),
            RequestResult.ProtocolError,
            Pb.FrameworkErrorCode.RequestProtocolError
        );
    }

    [Fact]
    public async Task Decode_failure_recovery_requires_schema_command_and_complete_nonzero_correlation()
    {
        await using var fixture = await WireAdmissionFixture.CreateAsync();
        // service-wire-v1.proto ServiceRecord oneof tags for v2, in protobuf hex.
        // Each nested request contains only field 1 (correlation), so validation fails.
        string[] requestTags =
        [
            "8a01", // NodeRequest
            "9a01", // ChannelRequest
            "b201", // SpotRequest
            "ca01", // ActorRequest
            "e201", // ActorJoin
            "b202", // BoundSessionBind
            "fa02", // UserSpotCreate
            "8203", // UserSpotClose
            "8a03", // ActorCreate
            "b203", // BoundSessionClose
        ];
        foreach (var tag in requestTags)
        {
            var head = Convert.FromHexString(tag + "0a08ffffffffffffffff7f");
            var reply = await fixture.SendAsync(fixture.CreateRequest(), head);
            AssertTerminal(
                reply,
                RequestResult.ProtocolError,
                Pb.FrameworkErrorCode.RequestProtocolError,
                expectedCorrelation: long.MaxValue
            );
            await fixture.AssertNoTerminalAsync(head[..^1]);
            await fixture.AssertNoTerminalAsync(Convert.FromHexString(tag + "020800"));
        }

        // ActorDestroy has a correlation field but uses one-way transfer in v2.
        string[] nonRequestTags = ["8201", "9201", "a201", "aa01", "c201", "da01"];
        foreach (var tag in nonRequestTags)
            await fixture.AssertNoTerminalAsync(Convert.FromHexString(tag + "020801"));

        foreach (var range in Pb.ServiceRecord.Descriptor.ToProto().ReservedRange)
        {
            for (var command = range.Start; command < range.End; command++)
            {
                using var stream = new MemoryStream();
                using var output = new CodedOutputStream(stream);
                output.WriteTag(command, WireFormat.WireType.LengthDelimited);
                output.WriteBytes(ByteString.CopyFrom(new byte[] { 8, 1 }));
                output.Flush();
                Assert.False(
                    ZLinkServiceWireCodec.TryDecodeServiceRecord(
                        stream.ToArray(),
                        out var record,
                        out _
                    )
                );
                Assert.Equal(WireCommand.None, record.CommandCase);
            }
        }
    }

    private static ActorJoinRequest CreateDirectRequest(
        RoutingId sourceRid,
        RoutingId targetRid,
        ulong targetNodeGeneration,
        ulong targetSpotGeneration,
        ulong correlation
    ) =>
        new(
            correlation,
            new ActorRef("actor-1", 1, "wire-admission", sourceRid),
            1,
            1,
            1,
            false,
            "target-spot",
            targetSpotGeneration,
            targetRid,
            targetNodeGeneration,
            1,
            1
        );

    private static Task<IReadOnlyList<Message>> SendRequestAsync(
        IDealerSocket source,
        ActorJoinRequest request
    )
    {
        var application = new ZLinkApplicationPayloadEnvelope(
            "JoinRequest",
            "application/json",
            "{}"u8.ToArray()
        );
        using var record = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(request, application),
            application.Payload.Span
        );
        return source
            .Request()
            .Message(record)
            .Timeout(TimeSpan.FromSeconds(2))
            .Async(CancellationToken.None)
            .Reply;
    }

    private static void AssertTerminal(
        IReadOnlyList<Message> parts,
        RequestResult expectedResult,
        Pb.FrameworkErrorCode expectedCode,
        ZLinkFrameworkErrorKind? expectedKind = null,
        ulong? expectedCorrelation = null
    )
    {
        try
        {
            Assert.Single(parts);
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeActorJoinReply(
                    parts,
                    out var reply,
                    out var completion,
                    out var error
                )
            );
            Assert.Null(completion);
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
            Assert.Equal((int)expectedResult, reply.TerminalResult);
            Assert.Equal((uint)expectedCode, reply.FailureCode);
            var terminal = Pb
                .ServiceRecord.Parser.ParseFrom(RawMeshPeerAdmission.ServiceHead(parts))
                .Reply;
            Assert.NotNull(terminal.Tail.OtherwiseCase);
            if (expectedCorrelation is { } correlation)
                Assert.Equal(correlation, terminal.Correlation);
            if (expectedKind is { } kind)
                Assert.Equal(
                    kind,
                    Assert
                        .IsType<ZLinkFrameworkException>(
                            ZLinkRequestFailureMapper.CreateCompletionException(
                                (RequestResult)reply.TerminalResult,
                                checked((int)reply.FailureCode),
                                "Actor Join"
                            )
                        )
                        .Kind
                );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    public enum ActorFenceMismatch
    {
        ObjectGeneration,
        NodeRid,
        NodeGeneration,
    }

    private sealed class WireAdmissionFixture : IAsyncDisposable
    {
        private const string MeshName = "wire-admission";
        internal const string ActorId = "actor-1";
        private const string TargetSpotId = "target-spot";
        private const string ActorType = "actor-type";
        private readonly IContext _sourceContext;
        private readonly IDealerSocket _source;
        private readonly TestCompletionPollerDriver _sourceCompletions;
        private readonly ServiceProvider _services;
        private readonly RoutingId _sourceRid;
        private readonly RoutingId _targetRid;
        private readonly ulong _targetNodeGeneration;
        private readonly ZLinkAuthoritySnapshot _actorAuthority;
        private readonly ZLinkAuthoritySnapshot _targetSpotAuthority;

        private WireAdmissionFixture(
            IContext sourceContext,
            IDealerSocket source,
            ServiceProvider services,
            ZLinkFrameworkRuntime runtime,
            RoutingId sourceRid,
            RoutingId targetRid,
            ulong targetNodeGeneration,
            ZLinkAuthoritySnapshot actorAuthority,
            ZLinkAuthoritySnapshot targetSpotAuthority
        )
        {
            _sourceContext = sourceContext;
            _source = source;
            _sourceCompletions = new TestCompletionPollerDriver(_source);
            _services = services;
            Runtime = runtime;
            _sourceRid = sourceRid;
            _targetRid = targetRid;
            _targetNodeGeneration = targetNodeGeneration;
            _actorAuthority = actorAuthority;
            _targetSpotAuthority = targetSpotAuthority;
        }

        internal ZLinkFrameworkRuntime Runtime { get; }

        internal static async Task<WireAdmissionFixture> CreateAsync(
            ActorFenceMismatch? mismatch = null,
            Func<ZLinkSpotActorJoinResult>? onJoin = null
        )
        {
            var provider = new ZLinkInMemoryProviderLocationStore();
            var store = new ZLinkProviderLocationRepository(provider);
            var registration = new ZLinkFrameworkRegistration
            {
                DefaultRequestTimeout = TimeSpan.FromSeconds(2),
                ImplicitHandlerAutoRegistrationEnabled = false,
            };
            registration.Locations.StoreInstance = provider;
            var locationOptions = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
            var locationRuntime = new ZLinkLocationRuntime(locationOptions, store);
            Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
            var locationResolvers = new ZLinkStoreLocationResolvers(
                store,
                new ZLinkOwnerLeaseTracker(store, locationOptions),
                options: locationOptions
            );
            var locationLifecycle = new ZLinkLocationLifecycle(locationRuntime, locationResolvers);
            var services = new ServiceCollection()
                .AddSingleton(onJoin ?? (() => ZLinkSpotActorJoinResult.Accept()))
                .AddSingleton(locationRuntime)
                .AddSingleton(locationLifecycle)
                .AddSingleton(locationResolvers)
                .AddSingleton(
                    new ZLinkLocationAddressResolvers(
                        locationResolvers,
                        new ZLinkSpotHandleRegistry()
                    )
                )
                .AddSingleton(new ZLinkSpotRetireTargetRuntime(null!, null!, registration))
                .BuildServiceProvider();
            var node = new ZLinkSpotNodeRegistration
            {
                SpotNodeName = MeshName,
                ObjectRole = ZLinkMeshNodeObjectRole.Server,
                ObjectRoleSelected = true,
                EntrySpotType = typeof(AdmissionEntrySpot),
                Router = new ZLinkSpotRouterCapabilityRegistration
                {
                    BindEndpoint = "tcp://127.0.0.1:0",
                    AcquisitionMode = ZLinkPeerAcquisitionMode.Manual,
                },
            };
            node.SpotFactories.Add(typeof(AdmissionSpot));
            node.UserSpotFactoryOptions[typeof(AdmissionSpot)] =
                new ZLinkUserSpotFactoryConfiguration();
            node.SpotRelocations[typeof(AdmissionSpot).FullName!] =
                new ZLinkObjectRelocationRegistration(
                    typeof(AdmissionSpot),
                    new ZLinkObjectPlacementOptions(),
                    PolicyKind: 1,
                    AdapterType: null,
                    AdapterInvoker: null
                );
            node.ActorRelocations[ActorType] = new ZLinkObjectRelocationRegistration(
                typeof(TestActor),
                new ZLinkObjectPlacementOptions(),
                PolicyKind: 1,
                AdapterType: null,
                AdapterInvoker: null
            );
            registration.SpotNodes[MeshName] = node;
            registration.ActorCatalog.Build(registration.SpotNodes.Values);
            var runtime = new ZLinkFrameworkRuntime(
                services,
                new ZLinkDotNetBackendAdapterFactory(),
                registration,
                new ZLinkHandlerRegistry([]),
                new ZLinkHandlerDispatcher(
                    services.GetRequiredService<IServiceScopeFactory>(),
                    registration
                )
            );
            await runtime.StartAsync(CancellationToken.None);
            try
            {
                var endpoint = runtime
                    .GetListenerStatus(ZLinkListenerKind.RouteMesh, MeshName)
                    .Endpoint;
                var targetNode = runtime.GetSpotNodeRuntime(MeshName).Node;
                var targetRid = targetNode.RoutingId;
                var targetNodeGeneration = targetNode.MeshStatus().LifecycleGeneration;
                var descriptor = (await store.ListMeshNodesAsync(MeshName, default)).Items.Single(
                    item => item.Rid == targetRid
                );
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    (
                        await store.UpdateMeshNodeAsync(
                            descriptor with
                            {
                                State = ZLinkFrameworkRuntimeState.Serving,
                                DescriptorRevision = checked(descriptor.DescriptorRevision + 1),
                            },
                            ZLinkLocationWriteIntent.Renew
                        )
                    ).Status
                );
                await runtime.GetOrCreateAsync<AdmissionSpot>(TargetSpotId);
                var targetSpotAuthority = Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await store.ReadAuthorityAsync(
                            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(TargetSpotId)
                        )
                    )
                    .Snapshot;

                var sourceOwner = $"source-owner-{Guid.NewGuid():N}";
                await store.ClaimLiveOwnerAsync(sourceOwner, TimeSpan.FromMinutes(5));
                var sourceRid = RoutingId.From($"source-{Guid.NewGuid():N}");
                var actorRow = InMemoryLocationStoreTests.Actor(sourceOwner, ActorId) with
                {
                    MeshName = MeshName,
                    ActorType = ActorType,
                    ActorRef = new ActorRef(ActorId, 1, MeshName, sourceRid),
                    OwnerNodeRid =
                        mismatch == ActorFenceMismatch.NodeRid
                            ? RoutingId.From($"different-source-{Guid.NewGuid():N}")
                            : sourceRid,
                    OwnerNodeGeneration = mismatch == ActorFenceMismatch.NodeGeneration ? 2UL : 1UL,
                };
                var actorAuthority = Assert.IsType<ZLinkAuthoritySnapshot>(
                    await AuthorityLocationTestFixture.PublishActorAsync(store, actorRow)
                );

                var sourceContext = Systems.Zlink.Zlink.CreateContext();
                var source = sourceContext.CreateDealerSocket();
                source.SetRoutingId(sourceRid);
                source.Connect(endpoint);
                await SendHelloAsync(source, MeshName, $"inproc://{sourceOwner}");
                using var admission = await RawMeshPeerAdmission.CompleteAsync(
                    source,
                    MeshName,
                    $"inproc://{sourceOwner}"
                );
                await WaitUntilAsync(() => targetNode.MeshStatus().AdmittedPeerCount == 1);
                // Transport liveness §3: a raw admitted peer answers the first probe.
                using var probe = await ReceiveAsync(source);
                Assert.True(
                    ServiceWireIngressTestDecoders.TryDecodeLiveness(
                        RawMeshPeerAdmission.ServiceHead(probe.Parts),
                        out var liveness,
                        out _
                    )
                );
                Assert.Equal(WireCommand.LivenessProbe, liveness.Command);
                using var ack = ZLinkRecordCodec.Encode(
                    ZLinkRecordKind.Service,
                    ZLinkServiceWireCodec.EncodeLiveness(WireCommand.LivenessAck, liveness.ProbeId)
                );
                await source.Send().Message(ack).Async(CancellationToken.None).Admitted;
                return new WireAdmissionFixture(
                    sourceContext,
                    source,
                    services,
                    runtime,
                    sourceRid,
                    targetRid,
                    targetNodeGeneration,
                    actorAuthority,
                    targetSpotAuthority
                );
            }
            catch
            {
                await runtime.StopAsync(CancellationToken.None);
                await services.DisposeAsync();
                throw;
            }
        }

        internal ActorJoinRequest CreateRequest()
        {
            var actorGeneration = _actorAuthority.ObjectGeneration;
            if (_actorAuthority.ObjectGeneration == 0)
                throw new InvalidOperationException("Actor authority generation is absent.");
            return new ActorJoinRequest(
                101,
                new ActorRef(ActorId, actorGeneration, MeshName, _sourceRid),
                ActorNodeGeneration: 1,
                ActorAuthorityOwnerGeneration: _actorAuthority.AuthorityOwnerGeneration,
                ActorOwnerLeaseGeneration: checked((ulong)_actorAuthority.OwnerLeaseGeneration),
                Entry: false,
                TargetSpotId,
                _targetSpotAuthority.ObjectGeneration,
                _targetRid,
                _targetNodeGeneration,
                _targetSpotAuthority.AuthorityOwnerGeneration,
                checked((ulong)_targetSpotAuthority.OwnerLeaseGeneration)
            );
        }

        internal async Task<ActorJoinRequest> CreateEntryRequestAsync()
        {
            var store = Runtime.Registration.Locations.ResolveStore()!;
            var descriptor = (await store.ListAllMeshNodesAsync(MeshName, default)).Single(item =>
                item.Rid == _targetRid
            );
            Assert.NotNull(descriptor.EntrySpotId);
            var authority = await store.ReadAuthorityAsync(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(descriptor.EntrySpotId)
            );
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(authority);
            return CreateRequest() with
            {
                Entry = true,
                TargetSpotId = descriptor.EntrySpotId,
                TargetSpotGeneration = descriptor.LifecycleGeneration,
                TargetAuthorityOwnerGeneration = descriptor.LifecycleGeneration,
                TargetOwnerLeaseGeneration = checked((ulong)descriptor.LeaseGeneration),
            };
        }

        internal async Task<IReadOnlyList<Message>> SendAsync(
            ActorJoinRequest request,
            byte[]? head = null
        )
        {
            var application = new ZLinkApplicationPayloadEnvelope(
                "JoinRequest",
                "application/json",
                "{}"u8.ToArray()
            );
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                head ?? ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(request, application),
                application.Payload.Span
            );
            var replyTask = _source
                .Request()
                .Message(record)
                .Timeout(TimeSpan.FromSeconds(2))
                .Async(CancellationToken.None)
                .Reply;
            return await replyTask.WaitAsync(TimeSpan.FromSeconds(2));
        }

        internal async Task AssertDiscardedAsync(byte[] head, byte[] correlatedInvalid)
        {
            await using var monitor = Runtime.GetSpotNodeRuntime(MeshName).Node.OpenMeshMonitor();
            var errors = monitor.Status().ProtocolErrors;
            await AssertNoTerminalAsync(head);
            AssertTerminal(
                await SendAsync(CreateRequest(), correlatedInvalid),
                RequestResult.ProtocolError,
                Pb.FrameworkErrorCode.RequestProtocolError
            );
            Assert.True(monitor.Status().ProtocolErrors >= errors + 2);
        }

        internal async Task AssertNoTerminalAsync(byte[] head)
        {
            using var message = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, head);
            var pending = _source
                .Request()
                .Message(message)
                .Timeout(TimeSpan.FromMilliseconds(20))
                .Async(CancellationToken.None)
                .Reply;
            var failure = await Assert.ThrowsAsync<ZlinkRequestException>(() =>
                pending.WaitAsync(TimeSpan.FromSeconds(2))
            );
            Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, failure.Result);
        }

        internal async Task AssertOneWayDiscardedAsync(byte[] head)
        {
            using var message = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, head);
            await _source.Send().Message(message).Async(CancellationToken.None).Admitted;
            AssertTerminal(
                await SendAsync(CreateRequest(), head),
                RequestResult.ProtocolError,
                Pb.FrameworkErrorCode.RequestProtocolError
            );
            using var unexpected = Received.Create();
            Assert.False(_source.Recv(unexpected, RecvFlags.DontWait));
        }

        public async ValueTask DisposeAsync()
        {
            _sourceCompletions.Dispose();
            await _source.DisposeAsync();
            await _sourceContext.DisposeAsync();
            await Runtime.StopAsync(CancellationToken.None);
            await _services.DisposeAsync();
        }

        internal static async Task SendHelloAsync(
            IDealerSocket source,
            string meshName,
            string sourceEndpoint
        )
        {
            var deadlineTimeout = TimeSpan.FromSeconds(2);
            var deadlineStarted = Stopwatch.GetTimestamp();
            while (true)
            {
                try
                {
                    var helloBytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
                        WireCommand.Hello,
                        meshName,
                        sourceEndpoint,
                        lifecycleGeneration: 1,
                        descriptorRevision: 1,
                        new Dictionary<string, uint>(StringComparer.Ordinal),
                        objectRole: (byte)ZLinkMeshNodeObjectRole.Server
                    );
                    using var hello = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, helloBytes);
                    await source.Send().Message(hello).Async(CancellationToken.None).Admitted;
                    return;
                }
                catch (ZlinkSubmitException)
                    when (Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout)
                {
                    await Task.Delay(10);
                }
            }
        }

        internal static async Task<Received> ReceiveAsync(IDealerSocket source)
        {
            var deadlineTimeout = TimeSpan.FromSeconds(2);
            var deadlineStarted = Stopwatch.GetTimestamp();
            while (Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout)
            {
                var received = Received.Create();
                if (source.Recv(received, RecvFlags.DontWait))
                    return received;
                received.Dispose();
                await Task.Delay(10);
            }
            throw new TimeoutException("Route admission reply was not received.");
        }

        internal static async Task WaitUntilAsync(Func<bool> condition)
        {
            var deadlineTimeout = TimeSpan.FromSeconds(2);
            var deadlineStarted = Stopwatch.GetTimestamp();
            while (!condition())
            {
                if (Stopwatch.GetElapsedTime(deadlineStarted) >= deadlineTimeout)
                    throw new TimeoutException("Wire admission setup did not complete.");
                await Task.Delay(10);
            }
        }
    }

    private sealed class AdmissionEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot
    {
        public IZLinkEntrySpotContext Context { get; } = context;
    }

    private sealed class AdmissionSpot(
        IZLinkSpotContext context,
        Func<ZLinkSpotActorJoinResult> onJoin
    ) : IZLinkSpot<TestActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(onJoin());

        public ValueTask OnJoinedActorAsync(TestActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(TestActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }
}
