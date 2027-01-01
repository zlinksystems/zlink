using System.Collections.Concurrent;
using Google.Protobuf;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed class BoundSessionSendSourceAcceptanceTests
{
    private static readonly RoutingId SourceNodeRid = RoutingId.From("session-node");
    private static readonly RoutingId TargetNodeRid = RoutingId.From("actor-node");
    private static readonly RoutingId SessionRid = RoutingId.From("session-1");
    private const ulong SourceNodeGeneration = 5;
    private const ulong TargetNodeGeneration = 7;
    private const string ActorId = "actor-1";
    private const ulong ActorObjectGeneration = 3;
    private const ulong BindingGeneration = 2;
    private const string SessionOwnerId = "session-owner-1";
    private const ulong InitialLeaseGeneration = 10;

    private static ZLinkActorBoundSession CreateBinding(
        ulong leaseGeneration = InitialLeaseGeneration,
        ulong bindingGeneration = BindingGeneration,
        ulong objectGeneration = ActorObjectGeneration,
        ulong sourceNodeGeneration = SourceNodeGeneration,
        ulong targetNodeGeneration = TargetNodeGeneration,
        RoutingId? sessionNodeRid = null,
        RoutingId? sessionRid = null
    ) =>
        new(
            SessionNodeRid: sessionNodeRid ?? SourceNodeRid,
            SessionRid: sessionRid ?? SessionRid,
            BindingToken: "binding-token-1",
            BindingGeneration: bindingGeneration,
            ObjectGeneration: objectGeneration,
            AuthorityOwnerGeneration: 4,
            MeshName: ZLinkMeshName.FromBoundary("mesh", "mesh"),
            TargetNodeGeneration: targetNodeGeneration,
            OwnerLeaseGeneration: 1,
            SessionOwnerNodeGeneration: sourceNodeGeneration,
            AcceptedHighWater: 0,
            SessionOwnerId: SessionOwnerId,
            SessionOwnerLeaseGeneration: leaseGeneration
        );

    private static MeshReceiveRecord CreateActorSendRecord(
        string packetName,
        bool bound = true,
        RoutingId? sourceNodeRid = null,
        ulong sourceNodeGeneration = SourceNodeGeneration,
        ulong objectGeneration = ActorObjectGeneration,
        ulong bindingGeneration = BindingGeneration,
        RoutingId? sessionRid = null,
        byte hopCount = 0
    )
    {
        var packet = new Pb.ActorSend
        {
            TargetActor = new Pb.ActorRouteFence
            {
                ActorId = ActorId,
                ActorObjectGeneration = objectGeneration,
                TargetNodeGeneration = TargetNodeGeneration,
            },
            PayloadDescriptor = new Pb.PayloadDescriptor
            {
                PacketName = packetName,
                ContentType = "application/json",
            },
        };
        if (bound)
        {
            packet.BoundSessionTail = new Pb.BoundSessionTail
            {
                SourceSessionRid = ByteString.CopyFrom((sessionRid ?? SessionRid).ToBytes()),
                SourceBindingGeneration = bindingGeneration,
                SourceSessionSequence = 1,
            };
        }
        return new MeshReceiveRecord(
            kind: MeshRecordKind.ActorSend,
            domain: MeshReadyDomains.Application,
            sourceNodeRid: sourceNodeRid ?? SourceNodeRid,
            sourceSpotId: "",
            sourceBindingGeneration: sourceNodeGeneration,
            sourceActor: default,
            operationId: new MeshOperationId(0, 1),
            operationKind: default,
            channelName: null,
            topic: null,
            applicationMetadata: null,
            partOffset: 0,
            partCount: 1,
            terminalResult: 0,
            failureErrno: 0,
            kindData: null,
            messageFollowHopCount: hopCount,
            actorPacket: packet
        );
    }

    private static (MeshReceiveRecord Record, IReadOnlyList<Message> Parts) CreateDisconnectRecord()
    {
        var packet = new Pb.ActorRequest
        {
            TargetActor = new Pb.ActorRouteFence
            {
                ActorId = ActorId,
                ActorObjectGeneration = ActorObjectGeneration,
                TargetNodeGeneration = TargetNodeGeneration,
            },
            PayloadDescriptor = new Pb.PayloadDescriptor
            {
                PacketName = ServiceWireValidator.CONSTANTS.frameworkMultipartPacketName,
                ContentType = ServiceWireValidator.CONSTANTS.frameworkMultipartContentType,
            },
        };
        var headerBytes = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(1),
                ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
                ZlinkStreamMetadata.Empty
            )
        );
        var bodyBytes = ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
            SourceNodeRid,
            SourceNodeGeneration,
            BindingGeneration
        );
        var record = new MeshReceiveRecord(
            kind: MeshRecordKind.ActorRequest,
            domain: MeshReadyDomains.Application,
            sourceNodeRid: SourceNodeRid,
            sourceSpotId: "",
            sourceBindingGeneration: SourceNodeGeneration,
            sourceActor: default,
            operationId: new MeshOperationId(0, 2),
            operationKind: default,
            channelName: null,
            topic: null,
            applicationMetadata: null,
            partOffset: 0,
            partCount: 2,
            terminalResult: 0,
            failureErrno: 0,
            kindData: null,
            actorPacket: packet
        );
        return (record, new[] { Message.From(headerBytes.ToArray()), Message.From(bodyBytes) });
    }

    private sealed class StubAcceptance(
        Func<
            RoutingId,
            ulong,
            CancellationToken,
            ValueTask<ZLinkServiceWireCodec.RequestSourceFence?>
        > handler
    ) : IZLinkBackendRequestSourceAcceptance
    {
        public int Calls;
        public bool UsesRememberedPeerOwners => true;

        public ZLinkServiceWireCodec.RequestSourceFence? TryGetRemembered(
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration
        ) => null;

        public ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptAsync(
            ZLinkServiceWireCodec.RequestSourceFence? polled,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref Calls);
            return handler(sourceNodeRid, sourceNodeGeneration, cancellationToken);
        }
    }

    [Fact]
    public async Task BoundSessionSend_AcceptedFromLocalBinding_WhenSenderLeaseMissing()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        node.SetRoutingId(TargetNodeRid);
        await using var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());
        var acceptance = new StubAcceptance(
            (_, _, _) =>
                ValueTask.FromException<ZLinkServiceWireCodec.RequestSourceFence?>(
                    new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "missing lease"
                    )
                )
        );
        var binding = CreateBinding();
        pump.SetRequestSourceAcceptance(acceptance);
        pump.SetBoundSessionLookup(id => id == ActorId ? binding : null, TargetNodeRid);

        using var batch = new MeshReceiveBatch();
        batch.Add(CreateActorSendRecord("Relay1"), new[] { Message.From("{}"u8.ToArray()) });
        var (disconnectRecord, disconnectParts) = CreateDisconnectRecord();
        batch.Add(disconnectRecord, disconnectParts);

        var sendSource = await pump.AcceptRecordSourceAsync(batch, 0, CancellationToken.None);
        Assert.NotNull(sendSource);

        var disconnectSource = await pump.AcceptRecordSourceAsync(batch, 1, CancellationToken.None);
        Assert.Null(disconnectSource);

        Assert.Equal(0, acceptance.Calls);
        Assert.Equal(SessionOwnerId, sendSource.Value.OwnerId);
        Assert.Equal(InitialLeaseGeneration, sendSource.Value.LeaseGeneration);
        Assert.Equal(SourceNodeRid, sendSource.Value.NodeRid);
        Assert.Equal(SourceNodeGeneration, sendSource.Value.NodeGeneration);
    }

    [Fact]
    public async Task BoundSessionSend_RecordsRefreshedSessionOwnerLeaseGeneration_FromCurrentBindingSnapshot()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        node.SetRoutingId(TargetNodeRid);
        await using var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());
        var acceptance = new StubAcceptance(
            (_, _, _) =>
                ValueTask.FromException<ZLinkServiceWireCodec.RequestSourceFence?>(
                    new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "missing lease"
                    )
                )
        );
        var binding = CreateBinding(leaseGeneration: InitialLeaseGeneration);
        pump.SetRequestSourceAcceptance(acceptance);
        pump.SetBoundSessionLookup(id => id == ActorId ? binding : null, TargetNodeRid);

        // Simulate Session owner lease token replacement on the Actor binding snapshot.
        binding = binding with
        {
            SessionOwnerLeaseGeneration = 15,
        };

        using var batch = new MeshReceiveBatch();
        batch.Add(
            CreateActorSendRecord("RelayRefreshed"),
            new[] { Message.From("{}"u8.ToArray()) }
        );

        var source = await pump.AcceptRecordSourceAsync(batch, 0, CancellationToken.None);
        Assert.Equal(0, acceptance.Calls);
        Assert.NotNull(source);
        Assert.Equal(15UL, source.Value.LeaseGeneration);
        Assert.Equal(SessionOwnerId, source.Value.OwnerId);
    }

    [Fact]
    public async Task BoundSessionSend_WithMismatchedIdentityOrUnbound_FallsThroughToStore()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        node.SetRoutingId(TargetNodeRid);
        await using var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());
        var acceptance = new StubAcceptance(
            (_, _, _) => ValueTask.FromResult<ZLinkServiceWireCodec.RequestSourceFence?>(null)
        );
        var binding = CreateBinding();
        pump.SetRequestSourceAcceptance(acceptance);
        pump.SetBoundSessionLookup(id => id == ActorId ? binding : null, TargetNodeRid);

        using var batch = new MeshReceiveBatch();
        batch.Add(
            CreateActorSendRecord("WrongNode", sourceNodeRid: RoutingId.From("other-node")),
            new[] { Message.From("{}"u8.ToArray()) }
        );
        batch.Add(
            CreateActorSendRecord("WrongGen", sourceNodeGeneration: SourceNodeGeneration + 1),
            new[] { Message.From("{}"u8.ToArray()) }
        );
        batch.Add(
            CreateActorSendRecord("WrongBindingGen", bindingGeneration: BindingGeneration + 1),
            new[] { Message.From("{}"u8.ToArray()) }
        );
        batch.Add(
            CreateActorSendRecord("WrongSession", sessionRid: RoutingId.From("session-other")),
            new[] { Message.From("{}"u8.ToArray()) }
        );
        batch.Add(
            CreateActorSendRecord("WrongObjectGen", objectGeneration: ActorObjectGeneration + 1),
            new[] { Message.From("{}"u8.ToArray()) }
        );
        batch.Add(
            CreateActorSendRecord("FollowedHop", hopCount: 1),
            new[] { Message.From("{}"u8.ToArray()) }
        );
        batch.Add(
            CreateActorSendRecord("UnboundSend", bound: false),
            new[] { Message.From("{}"u8.ToArray()) }
        );

        for (var i = 0; i < batch.Count; i++)
        {
            var result = await pump.AcceptRecordSourceAsync(batch, i, CancellationToken.None);
            Assert.Null(result);
        }
        Assert.Equal(7, acceptance.Calls);
    }

    private static Message[] CreateStreamSendParts(string packetName)
    {
        var headerBytes = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                default,
                packetName,
                ZlinkStreamMetadata.Empty
            )
        );
        return [Message.From(headerBytes.ToArray()), Message.From("{}"u8.ToArray())];
    }

    private static Message[] CreateDisconnectParts(ulong sourceNodeGeneration)
    {
        var headerBytes = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(1),
                ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
                ZlinkStreamMetadata.Empty
            )
        );
        var bodyBytes = ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
            SourceNodeRid,
            sourceNodeGeneration,
            BindingGeneration
        );
        return [Message.From(headerBytes.ToArray()), Message.From(bodyBytes)];
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!condition())
        {
            if (DateTime.UtcNow >= deadline)
                throw new TimeoutException("Condition was not satisfied before timeout.");
            await Task.Delay(10);
        }
    }

    [Fact]
    public async Task FastPathBoundSessionSend_AndDisconnect_DoNotOvertakeEarlierMessageWaitingOnStore()
    {
        var storeEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseStore = new TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var acceptance = new StubAcceptance(
            async (_, _, _) =>
            {
                storeEntered.TrySetResult();
                return await releaseStore.Task.ConfigureAwait(false);
            }
        );

        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "mesh");
        await using var target = new ZLinkManagedMeshNode(context, "mesh");
        source.SetRoutingId(SourceNodeRid);
        target.SetRoutingId(TargetNodeRid);
        source.SetBind("tcp://127.0.0.1:0");
        target.SetBind("tcp://127.0.0.1:0");
        source.Start();
        target.Start();

        source.ConnectPeer(target.Status().LocalEndpoint, TargetNodeRid);
        await WaitUntilAsync(
            () => source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1,
            TimeSpan.FromSeconds(30)
        );

        var actorRef = target.CreateReservedActor(
            ActorId,
            ActorObjectGeneration,
            authorityOwnerGeneration: 4
        );
        var entrySpot = (ZLinkManagedSpot)target.EntrySpot();
        var binding = CreateBinding(
            objectGeneration: actorRef.ObjectGeneration,
            sourceNodeGeneration: source.LifecycleGeneration,
            targetNodeGeneration: target.LifecycleGeneration
        );

        await using var targetPump = new ZLinkMeshDispatchPump(
            target,
            new ZLinkMeshCompletionTable()
        );
        targetPump.SetRequestSourceAcceptance(acceptance);
        targetPump.SetBoundSessionLookup(id => id == ActorId ? binding : null, TargetNodeRid);

        var observed = new ConcurrentQueue<string>();
        var allDelivered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var barrierReached = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        targetPump.RegisterSpot(entrySpot.SpotId, entrySpot);
        targetPump.SetDispatchHandler(
            entrySpot.SpotId,
            info =>
            {
                if (
                    info.Event == ZLinkBackendSpotDispatchEvent.ActorReadable
                    && info.ActorParts is { Count: > 0 } parts
                )
                {
                    try
                    {
                        var streamHeader = ZLinkStreamProtocolDefaults.DecodeHeader(
                            parts[0].Message.ToArray()
                        );
                        if (ZLinkActorBoundSessionRelay.IsSessionDisconnectedPacket(streamHeader))
                        {
                            observed.Enqueue("disconnect");
                            using var okReply = Message.From(Array.Empty<byte>());
                            parts[0].DirectReply?.Invoke([okReply]);
                        }
                        else
                        {
                            observed.Enqueue(streamHeader.Name);
                        }
                        if (observed.Count == 3)
                            allDelivered.TrySetResult();
                    }
                    finally
                    {
                        foreach (var part in parts)
                            part.Message.Dispose();
                        info.ActorPayloadOwner?.Dispose();
                    }
                }
                return (ValueTask.CompletedTask, null);
            }
        );
        targetPump.SetNodeRouteHandler(
            (records, _) =>
            {
                foreach (var record in records)
                    record.Dispose();
                barrierReached.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        targetPump.EnsureStarted();

        try
        {
            // 1) Unbound ActorSend enters Store acceptance wait on target pump.
            var storeWaitParts = CreateStreamSendParts("StoreWaitSend");
            try
            {
                var wire1 = ZLinkServiceWireCodec.CreateActorRecord(
                    request: false,
                    correlation: 0,
                    operation: new MeshOperationId(0, 1),
                    actor: actorRef,
                    targetGeneration: target.LifecycleGeneration,
                    authorityGeneration: 4,
                    leaseGeneration: 1,
                    payloadBytes: ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(
                        storeWaitParts
                    )
                );
                await source
                    .SubmitActorPacketAsync(
                        TargetNodeRid,
                        target.LifecycleGeneration,
                        wire1,
                        storeWaitParts,
                        correlation: 0,
                        timeout: TimeSpan.FromSeconds(30),
                        complete: null,
                        CancellationToken.None
                    )
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(30));
            }
            finally
            {
                foreach (var part in storeWaitParts)
                    part.Dispose();
            }
            await storeEntered.Task.WaitAsync(TimeSpan.FromSeconds(30));

            // 2) Fast-path bound session Send arrives while (1) is waiting on Store.
            var fastBoundParts = CreateStreamSendParts("FastBoundSend");
            try
            {
                var wire2 = ZLinkServiceWireCodec.CreateActorRecord(
                    request: false,
                    correlation: 0,
                    operation: new MeshOperationId(0, 2),
                    actor: actorRef,
                    targetGeneration: target.LifecycleGeneration,
                    authorityGeneration: 4,
                    leaseGeneration: 1,
                    payloadBytes: ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(
                        fastBoundParts
                    ),
                    boundSession: new Pb.BoundSessionTail
                    {
                        SourceSessionRid = ByteString.CopyFrom(SessionRid.ToBytes()),
                        SourceBindingGeneration = BindingGeneration,
                        SourceSessionSequence = 1,
                    }
                );
                await source
                    .SubmitActorPacketAsync(
                        TargetNodeRid,
                        target.LifecycleGeneration,
                        wire2,
                        fastBoundParts,
                        correlation: 0,
                        timeout: TimeSpan.FromSeconds(30),
                        complete: null,
                        CancellationToken.None
                    )
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(30));
            }
            finally
            {
                foreach (var part in fastBoundParts)
                    part.Dispose();
            }

            // 3) Disconnect notification arrives after (2).
            var disconnectParts = CreateDisconnectParts(source.LifecycleGeneration);
            try
            {
                var wire3 = ZLinkServiceWireCodec.CreateActorRecord(
                    request: true,
                    correlation: 1,
                    operation: new MeshOperationId(0, 3),
                    actor: actorRef,
                    targetGeneration: target.LifecycleGeneration,
                    authorityGeneration: 4,
                    leaseGeneration: 1,
                    payloadBytes: ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(
                        disconnectParts
                    )
                );
                await source
                    .SubmitActorPacketAsync(
                        TargetNodeRid,
                        target.LifecycleGeneration,
                        wire3,
                        disconnectParts,
                        correlation: 1,
                        timeout: TimeSpan.FromSeconds(30),
                        complete: (_, _) => ValueTask.CompletedTask,
                        CancellationToken.None
                    )
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(30));
            }
            finally
            {
                foreach (var part in disconnectParts)
                    part.Dispose();
            }

            // 4) Node barrier over the same ordered peer pipe confirms (2) and (3)
            //    were already received into target's actor mailbox.
            using (var barrierPart = Message.From("barrier"u8.ToArray()))
            {
                Assert.Equal(SubmitResult.Ok, source.SendToNode(TargetNodeRid, [barrierPart]));
            }
            await barrierReached.Task.WaitAsync(TimeSpan.FromSeconds(30));

            Assert.Empty(observed);
            Assert.Equal(1, acceptance.Calls);

            releaseStore.SetResult(
                new ZLinkServiceWireCodec.RequestSourceFence(
                    "other-owner",
                    1,
                    SourceNodeRid,
                    source.LifecycleGeneration
                )
            );
            await allDelivered.Task.WaitAsync(TimeSpan.FromSeconds(30));
            Assert.Equal(1, acceptance.Calls);
            Assert.Equal(
                new[] { "StoreWaitSend", "FastBoundSend", "disconnect" },
                observed.ToArray()
            );
        }
        finally
        {
            releaseStore.TrySetResult(null);
        }
    }
}
