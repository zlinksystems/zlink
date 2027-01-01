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
            TargetNodeGeneration: TargetNodeGeneration,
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
    public async Task BoundSessionSend_AcceptedFromLocalBinding_AndPrecedesDisconnect_WhenSenderLeaseMissing()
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

        var observed = new List<string>();
        var sendSource = await pump.AcceptRecordSourceAsync(batch, 0, CancellationToken.None);
        Assert.NotNull(sendSource);
        observed.Add("Relay1");

        var disconnectSource = await pump.AcceptRecordSourceAsync(batch, 1, CancellationToken.None);
        Assert.Null(disconnectSource);
        observed.Add("disconnect");

        Assert.Equal(0, acceptance.Calls);
        Assert.Equal(new[] { "Relay1", "disconnect" }, observed);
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

        using var batch = new MeshReceiveBatch();
        batch.Add(
            CreateActorSendRecord("StoreWaitSend", bound: false),
            new[] { Message.From("{}"u8.ToArray()) }
        );
        batch.Add(
            CreateActorSendRecord("FastBoundSend", bound: true),
            new[] { Message.From("{}"u8.ToArray()) }
        );
        var (disconnectRecord, disconnectParts) = CreateDisconnectRecord();
        batch.Add(disconnectRecord, disconnectParts);

        var binding = CreateBinding();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        node.SetRoutingId(TargetNodeRid);
        await using var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());
        pump.SetRequestSourceAcceptance(acceptance);
        pump.SetBoundSessionLookup(id => id == ActorId ? binding : null, TargetNodeRid);

        var observed = new ConcurrentQueue<string>();
        var drainTask = Task.Run(async () =>
        {
            for (var i = 0; i < batch.Count; i++)
            {
                await pump.AcceptRecordSourceAsync(batch, i, CancellationToken.None);
                observed.Enqueue(
                    i == 2
                        ? "disconnect"
                        : ((Pb.ActorSend)batch[i].ActorPacket!).PayloadDescriptor.PacketName
                );
            }
        });

        await storeEntered.Task.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(3, batch.Count);
        Assert.False(drainTask.IsCompleted);
        Assert.Empty(observed);
        Assert.Equal(1, acceptance.Calls);

        releaseStore.SetResult(
            new ZLinkServiceWireCodec.RequestSourceFence(
                "other-owner",
                1,
                SourceNodeRid,
                SourceNodeGeneration
            )
        );
        await drainTask.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(1, acceptance.Calls);
        Assert.Equal(new[] { "StoreWaitSend", "FastBoundSend", "disconnect" }, observed.ToArray());
    }
}
