package systems.zlink.framework.runtime.spots;

import com.google.protobuf.ByteString;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import zlink.framework.service.v1.ServiceWireV1;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Semantic projection of the five canonical relocation controls. */
final class ZLinkCanonicalRelocationProtocol {
    private static final int ROLE_SOURCE = 1;
    private static final int ROLE_TARGET = 2;
    //  Schema bounds relocationLogicalBytes / relocationChunkCount /
    //  relocationChunkBytes (service-wire-v1.schema.json).
    static final long PAYLOAD_TOTAL_LENGTH_BOUND = ServiceWireValidator.BOUNDS.relocationEnvelopeBytes;
    static final int PAYLOAD_CHUNK_COUNT_BOUND = (int) ServiceWireValidator.BOUNDS.relocationChunkCount;
    static final int CHUNK_DATA_BYTES_BOUND = (int) ServiceWireValidator.BOUNDS.relocationChunkBytes;

    private ZLinkCanonicalRelocationProtocol() {}

    static byte[] encodePrepare(Prepare value) {
        var prepare = ServiceWireV1.RelocationPrepare.newBuilder()
                .setRelocation(generatedId(value.id()))
                .setTargetAttemptGeneration(value.targetAttemptGeneration())
                .setCoordinator(generatedCoordinator(value.coordinator()))
                .setTarget(generatedTarget(value.target()))
                .setInitiatorRole(ServiceWireV1.RelocationRole.RELOCATION_ROLE_SOURCE)
                .setObject(generatedObject(value.object()))
                .setSourceNodeRid(ByteString.copyFrom(value.sourceNodeRid().toBytes()))
                .setSourceNodeGeneration(value.sourceNodeGeneration())
                .setPayloadTotalLength(value.manifest().totalLength())
                .setPayloadChunkCount(value.manifest().chunkCount())
                .setPayloadChecksumCrc32C((int) value.manifest().checksumCrc32c())
                .setApplicationVersion(value.applicationVersion())
                .setDeadlineUnixMs(value.deadlineUnixMs());
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder().setRelocationPrepare(prepare).build());
    }

    static Prepare decodePrepare(byte[] encoded) {
        return projectPrepare(read(encoded, ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_PREPARE)
                .getRelocationPrepare());
    }

    static Prepare projectPrepare(ServiceWireV1.RelocationPrepare value) {
        return new Prepare(
                projectId(value.getRelocation()), value.getTargetAttemptGeneration(),
                projectCoordinator(value.getCoordinator()), projectTarget(value.getTarget()),
                SOURCE, projectObject(value.getObject()), RoutingId.from(value.getSourceNodeRid().toByteArray()),
                value.getSourceNodeGeneration(),
                new Manifest(value.getPayloadTotalLength(), value.getPayloadChunkCount(),
                        Integer.toUnsignedLong(value.getPayloadChecksumCrc32C())),
                value.getApplicationVersion(), value.getDeadlineUnixMs());
    }

    static ServiceWireV1.ServiceRecord read(
            byte[] bytes, ServiceWireV1.ServiceRecord.CommandCase expected) {
        var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(bytes));
        ZLinkServiceM6AWireCodec.validateRecord(record, 1, -1);
        if (record.getCommandCase() != expected) {
            throw invalid("command");
        }
        return record;
    }

    private static ServiceWireV1.RelocationId generatedId(UUID id) {
        return ServiceWireV1.RelocationId.newBuilder()
                .setHigh(id.getMostSignificantBits()).setLow(id.getLeastSignificantBits()).build();
    }

    private static UUID projectId(ServiceWireV1.RelocationId id) {
        return new UUID(id.getHigh(), id.getLow());
    }

    private static ServiceWireV1.RelocationCoordinatorFence generatedCoordinator(Coordinator value) {
        return ServiceWireV1.RelocationCoordinatorFence.newBuilder()
                .setCoordinatorOwnerId(value.ownerId())
                .setCoordinatorLeaseGeneration(value.ownerLeaseGeneration())
                .setCoordinatorNodeRid(ByteString.copyFrom(value.nodeRid().toBytes()))
                .setCoordinatorNodeGeneration(value.nodeGeneration())
                .setExpectedAuthorityStoreVersion(value.expectedAuthorityStoreVersion()).build();
    }

    private static Coordinator projectCoordinator(ServiceWireV1.RelocationCoordinatorFence value) {
        return new Coordinator(value.getCoordinatorOwnerId(), value.getCoordinatorLeaseGeneration(),
                RoutingId.from(value.getCoordinatorNodeRid().toByteArray()),
                value.getCoordinatorNodeGeneration(), value.getExpectedAuthorityStoreVersion());
    }

    private static ServiceWireV1.RelocationTargetFence generatedTarget(Target value) {
        return ServiceWireV1.RelocationTargetFence.newBuilder()
                .setTargetNodeRid(ByteString.copyFrom(value.nodeRid().toBytes()))
                .setTargetNodeGeneration(value.nodeGeneration())
                .setTargetOwnerId(value.ownerId())
                .setTargetOwnerLeaseGeneration(value.ownerLeaseGeneration()).build();
    }

    private static Target projectTarget(ServiceWireV1.RelocationTargetFence value) {
        return new Target(RoutingId.from(value.getTargetNodeRid().toByteArray()),
                value.getTargetNodeGeneration(), value.getTargetOwnerId(), value.getTargetOwnerLeaseGeneration());
    }

    private static ServiceWireV1.RelocationObjectIdentity generatedObject(ObjectFence value) {
        var object = ServiceWireV1.RelocationObjectIdentity.newBuilder();
        switch (value.kind()) {
            case 1 -> object.setCase1(ServiceWireV1.RelocationObjectIdentity.Case1.newBuilder()
                    .setActorId(value.objectId()).setActorObjectGeneration(value.objectGeneration())
                    .setExpectedAuthorityOwnerGeneration(value.expectedAuthorityOwnerGeneration()));
            case 2 -> object.setCase2(ServiceWireV1.RelocationObjectIdentity.Case2.newBuilder()
                    .setSpotId(value.objectId()).setSpotObjectGeneration(value.objectGeneration())
                    .setExpectedAuthorityOwnerGeneration(value.expectedAuthorityOwnerGeneration()));
            case 3 -> object.setCase3(ServiceWireV1.RelocationObjectIdentity.Case3.newBuilder()
                    .setInstanceType(value.stableType()).setSpotId(value.objectId())
                    .setObjectGeneration(value.objectGeneration()));
            default -> throw invalid("object kind");
        }
        return object.build();
    }

    private static ObjectFence projectObject(ServiceWireV1.RelocationObjectIdentity value) {
        return switch (value.getSelectedCaseCase()) {
            case CASE_1 -> new ObjectFence(1, value.getCase1().getActorId(), "",
                    value.getCase1().getActorObjectGeneration(),
                    value.getCase1().getExpectedAuthorityOwnerGeneration());
            case CASE_2 -> new ObjectFence(2, value.getCase2().getSpotId(), "",
                    value.getCase2().getSpotObjectGeneration(),
                    value.getCase2().getExpectedAuthorityOwnerGeneration());
            case CASE_3 -> new ObjectFence(3, value.getCase3().getSpotId(),
                    value.getCase3().getInstanceType(), value.getCase3().getObjectGeneration(), 0);
            default -> throw invalid("object kind");
        };
    }

    static byte[] encodeReady(Ready value) {
        return ZLinkServiceM6AWireCodec.encodeRecord(ServiceWireV1.ServiceRecord.newBuilder()
                .setRelocationReady(ServiceWireV1.RelocationReady.newBuilder()
                        .setRelocation(generatedId(value.id()))
                        .setTargetAttemptGeneration(value.targetAttemptGeneration())
                        .setCoordinator(generatedCoordinator(value.coordinator()))
                        .setTarget(generatedTarget(value.target()))
                        .setObject(generatedObject(value.object()))
                        .setSenderRole(ServiceWireV1.RelocationRole.RELOCATION_ROLE_TARGET))
                .build());
    }

    static Ready decodeReady(byte[] encoded) {
        return projectReady(read(encoded, ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_READY)
                .getRelocationReady());
    }

    static Ready projectReady(ServiceWireV1.RelocationReady value) {
        return new Ready(projectId(value.getRelocation()), value.getTargetAttemptGeneration(),
                projectCoordinator(value.getCoordinator()), projectTarget(value.getTarget()),
                projectObject(value.getObject()), TARGET);
    }

    static byte[] encodeFailed(Failed value) {
        return ZLinkServiceM6AWireCodec.encodeRecord(ServiceWireV1.ServiceRecord.newBuilder()
                .setRelocationFailed(ServiceWireV1.RelocationFailed.newBuilder()
                        .setRelocation(generatedId(value.id()))
                        .setTargetAttemptGeneration(value.targetAttemptGeneration())
                        .setCoordinator(generatedCoordinator(value.coordinator()))
                        .setTarget(generatedTarget(value.target()))
                        .setObject(generatedObject(value.object()))
                        .setSenderRole(ServiceWireV1.RelocationRole.RELOCATION_ROLE_TARGET)
                        .setFailureCodeValue(Math.toIntExact(value.failureCode()) + 1))
                .build());
    }

    static Failed decodeFailed(byte[] encoded) {
        return projectFailed(read(encoded, ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_FAILED)
                .getRelocationFailed());
    }

    static Failed projectFailed(ServiceWireV1.RelocationFailed value) {
        return new Failed(projectId(value.getRelocation()), value.getTargetAttemptGeneration(),
                projectCoordinator(value.getCoordinator()), projectTarget(value.getTarget()),
                projectObject(value.getObject()), TARGET, value.getFailureCodeValue() - 1);
    }

    static List<byte[]> encodeData(Data value) {
        var frozen = value.frozen();
        var head = ServiceWireV1.ServiceRecord.newBuilder()
                .setRelocationData(ServiceWireV1.RelocationData.newBuilder()
                        .setRelocation(generatedId(value.id()))
                        .setTargetAttemptGeneration(value.targetAttemptGeneration())
                        .setCoordinator(generatedCoordinator(value.coordinator()))
                        .setSenderRole(ServiceWireV1.RelocationRole.RELOCATION_ROLE_SOURCE)
                        .setObject(generatedObject(value.object()))
                        .setRecord(frozen.header()))
                .build();
        return frozen.payload() == null
                ? List.of(head.toByteArray())
                : List.of(head.toByteArray(), frozen.payload());
    }

    static Data decodeData(List<byte[]> frames) {
        var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(frames.getFirst()));
        byte[] payload = frames.size() == 2 ? frames.get(1) : null;
        ZLinkServiceM6AWireCodec.validateRecord(record, frames.size(), payload == null ? -1 : payload.length);
        if (!record.hasRelocationData()) {
            throw invalid("data command");
        }
        return projectData(record.getRelocationData(), payload);
    }

    static Data projectData(ServiceWireV1.RelocationData value, byte[] payload) {
        return new Data(projectId(value.getRelocation()), value.getTargetAttemptGeneration(),
                projectCoordinator(value.getCoordinator()), SOURCE, projectObject(value.getObject()),
                new ZLinkServiceFrozenRecordCodec.WireRecord(value.getRecord(), payload));
    }

    static byte[] encodeCutover(Cutover value) {
        return ZLinkServiceM6AWireCodec.encodeRecord(ServiceWireV1.ServiceRecord.newBuilder()
                .setRelocationCutover(ServiceWireV1.RelocationCutover.newBuilder()
                        .setRelocation(generatedId(value.id()))
                        .setTargetAttemptGeneration(value.targetAttemptGeneration())
                        .setCoordinator(generatedCoordinator(value.coordinator()))
                        .setSenderRole(ServiceWireV1.RelocationRole.RELOCATION_ROLE_SOURCE)
                        .setObject(generatedObject(value.object()))
                        .setBoundaryRecordCount(value.boundaryRecordCount())
                        .setBoundaryChecksumCrc32C((int) value.boundaryChecksumCrc32c()))
                .build());
    }

    static Cutover decodeCutover(byte[] encoded) {
        return projectCutover(read(encoded, ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_CUTOVER)
                .getRelocationCutover());
    }

    static Cutover projectCutover(ServiceWireV1.RelocationCutover value) {
        return new Cutover(projectId(value.getRelocation()), value.getTargetAttemptGeneration(),
                projectCoordinator(value.getCoordinator()), SOURCE, projectObject(value.getObject()),
                value.getBoundaryRecordCount(), Integer.toUnsignedLong(value.getBoundaryChecksumCrc32C()));
    }

    static byte[] encodeState(State value) {
        return ZLinkServiceM6AWireCodec.encodeRecord(ServiceWireV1.ServiceRecord.newBuilder()
                .setRelocationState(ServiceWireV1.RelocationState.newBuilder()
                        .setRelocation(generatedId(value.id()))
                        .setTargetAttemptGeneration(value.targetAttemptGeneration())
                        .setCoordinator(generatedCoordinator(value.coordinator()))
                        .setSenderRole(ServiceWireV1.RelocationRole.RELOCATION_ROLE_SOURCE)
                        .setObject(generatedObject(value.object()))
                        .setChunkOrdinal((int) value.chunkOrdinal())
                        .setChunkData(ByteString.copyFrom(value.chunkData())))
                .build());
    }

    static State decodeState(byte[] encoded) {
        return projectState(read(encoded, ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_STATE)
                .getRelocationState());
    }

    static State projectState(ServiceWireV1.RelocationState value) {
        return new State(projectId(value.getRelocation()), value.getTargetAttemptGeneration(),
                projectCoordinator(value.getCoordinator()), SOURCE, projectObject(value.getObject()),
                Integer.toUnsignedLong(value.getChunkOrdinal()), value.getChunkData().toByteArray());
    }

    private static IllegalArgumentException invalid(String field) {
        return new IllegalArgumentException("invalid canonical relocation " + field);
    }

    record Coordinator(
            String ownerId,
            long ownerLeaseGeneration,
            RoutingId nodeRid,
            long nodeGeneration,
            String expectedAuthorityStoreVersion) {
        Coordinator {
            requireText(ownerId, "ownerId");
            requireNonZero(ownerLeaseGeneration, "ownerLeaseGeneration");
            Objects.requireNonNull(nodeRid, "nodeRid");
            requireNonZero(nodeGeneration, "nodeGeneration");
            requireText(expectedAuthorityStoreVersion, "expectedAuthorityStoreVersion");
        }
    }

    record Target(
            RoutingId nodeRid, long nodeGeneration, String ownerId, long ownerLeaseGeneration) {
        Target {
            Objects.requireNonNull(nodeRid, "nodeRid");
            requireNonZero(nodeGeneration, "nodeGeneration");
            requireText(ownerId, "ownerId");
            requireNonZero(ownerLeaseGeneration, "ownerLeaseGeneration");
        }
    }

    record ObjectFence(
            int kind,
            String objectId,
            String stableType,
            long objectGeneration,
            long expectedAuthorityOwnerGeneration) {
        ObjectFence {
            if (kind < 1 || kind > 3) {
                throw invalid("object kind");
            }
            requireText(objectId, "objectId");
            stableType = stableType == null ? "" : stableType;
            requireNonZero(objectGeneration, "objectGeneration");
            if (kind == 3) {
                requireText(stableType, "stableType");
                if (expectedAuthorityOwnerGeneration != 0) {
                    throw invalid("instance owner generation");
                }
            } else {
                requireNonZero(
                        expectedAuthorityOwnerGeneration, "expectedAuthorityOwnerGeneration");
                if (!stableType.isEmpty()) {
                    throw invalid("stateful object stable type");
                }
            }
        }
    }

    /** Direct-transfer payload manifest carried by PREPARE (spec 28 §4.2). */
    record Manifest(long totalLength, int chunkCount, long checksumCrc32c) {
        Manifest {
            if (totalLength < 0 || totalLength > PAYLOAD_TOTAL_LENGTH_BOUND) {
                throw invalid("payload total length");
            }
            if (chunkCount < 0 || chunkCount > PAYLOAD_CHUNK_COUNT_BOUND) {
                throw invalid("payload chunk count");
            }
            if (checksumCrc32c < 0 || checksumCrc32c > ServiceWireValidator.BOUNDS.uint32Max) {
                throw invalid("payload checksum");
            }
        }
    }

    record Prepare(
            UUID id,
            long targetAttemptGeneration,
            Coordinator coordinator,
            Target target,
            int initiatorRole,
            ObjectFence object,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            Manifest manifest,
            long applicationVersion,
            // The source operation's absolute deadline; the target ends its Session-route
            // wait with it (relocation §4.3).
            long deadlineUnixMs) {
        Prepare {
            requireIdentity(id, targetAttemptGeneration);
            Objects.requireNonNull(coordinator, "coordinator");
            Objects.requireNonNull(target, "target");
            if (initiatorRole != ROLE_SOURCE) {
                throw invalid("prepare sender role");
            }
            Objects.requireNonNull(object, "object");
            Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
            requireNonZero(sourceNodeGeneration, "sourceNodeGeneration");
            Objects.requireNonNull(manifest, "manifest");
            requireNonZero(deadlineUnixMs, "deadlineUnixMs");
        }
    }

    record Ready(
            UUID id,
            long targetAttemptGeneration,
            Coordinator coordinator,
            Target target,
            ObjectFence object,
            int senderRole) {
        Ready {
            requireIdentity(id, targetAttemptGeneration);
            Objects.requireNonNull(coordinator, "coordinator");
            Objects.requireNonNull(target, "target");
            Objects.requireNonNull(object, "object");
            if (senderRole != ROLE_TARGET) {
                throw invalid("ready sender role");
            }
        }
    }

    /** Explicit pre-cutover target failure (spec 28 §3.4). */
    record Failed(
            UUID id,
            long targetAttemptGeneration,
            Coordinator coordinator,
            Target target,
            ObjectFence object,
            int senderRole,
            long failureCode) {
        Failed {
            requireIdentity(id, targetAttemptGeneration);
            Objects.requireNonNull(coordinator, "coordinator");
            Objects.requireNonNull(target, "target");
            Objects.requireNonNull(object, "object");
            if (senderRole != ROLE_TARGET) {
                throw invalid("failure sender role");
            }
            if (failureCode <= 0 || failureCode > ServiceWireValidator.BOUNDS.uint32Max) {
                throw invalid("failure code");
            }
        }
    }

    record Data(
            UUID id,
            long targetAttemptGeneration,
            Coordinator coordinator,
            int senderRole,
            ObjectFence object,
            ZLinkServiceFrozenRecordCodec.WireRecord frozen) {
        Data(UUID id, long targetAttemptGeneration, Coordinator coordinator, int senderRole,
                ObjectFence object, byte[] frozenRecord) {
            this(id, targetAttemptGeneration, coordinator, senderRole, object,
                    ZLinkServiceFrozenRecordCodec.toWire(frozenRecord));
        }

        byte[] frozenRecord() {
            return ZLinkServiceFrozenRecordCodec.fromWire(frozen.header(), frozen.payload());
        }
    }

    record Cutover(
            UUID id,
            long targetAttemptGeneration,
            Coordinator coordinator,
            int senderRole,
            ObjectFence object,
            long boundaryRecordCount,
            long boundaryChecksumCrc32c) {
        Cutover {
            requireIdentity(id, targetAttemptGeneration);
            Objects.requireNonNull(coordinator, "coordinator");
            if (senderRole != ROLE_SOURCE) {
                throw invalid("cutover sender role");
            }
            Objects.requireNonNull(object, "object");
            if (boundaryRecordCount < 0) {
                throw invalid("boundary record count");
            }
            if (boundaryChecksumCrc32c < 0 || boundaryChecksumCrc32c > ServiceWireValidator.BOUNDS.uint32Max) {
                throw invalid("boundary checksum");
            }
        }
    }

    /** One direct-transfer state chunk (spec 28 §4.2, command 52). */
    record State(
            UUID id,
            long targetAttemptGeneration,
            Coordinator coordinator,
            int senderRole,
            ObjectFence object,
            long chunkOrdinal,
            byte[] chunkData) {
        State {
            requireIdentity(id, targetAttemptGeneration);
            Objects.requireNonNull(coordinator, "coordinator");
            if (senderRole != ROLE_SOURCE) {
                throw invalid("state sender role");
            }
            Objects.requireNonNull(object, "object");
            if (chunkOrdinal < 0 || chunkOrdinal > ServiceWireValidator.BOUNDS.uint32Max) {
                throw invalid("chunk ordinal");
            }
            chunkData = Objects.requireNonNull(chunkData, "chunkData").clone();
            if (chunkData.length > CHUNK_DATA_BYTES_BOUND) {
                throw invalid("chunk data length");
            }
        }

        @Override
        public byte[] chunkData() {
            return chunkData.clone();
        }
    }

    static final int SOURCE = ROLE_SOURCE;
    static final int TARGET = ROLE_TARGET;

    private static void requireIdentity(UUID id, long attempt) {
        Objects.requireNonNull(id, "id");
        if (id.getMostSignificantBits() == 0 && id.getLeastSignificantBits() == 0) {
            throw invalid("relocation id");
        }
        requireNonZero(attempt, "targetAttemptGeneration");
    }

    private static void requireNonZero(long value, String field) {
        // Every caller passes an opaque *Generation/attempt token sourced
        // from a remote .NET `ulong` (spec 01-glossary "Lifecycle
        // generation": "형태: 0이 아닌 opaque equality token. 숫자 크기로
        // 실행 순서를 판단하지 않는다." / ".NET 표기: ulong
        // LifecycleGeneration"). A ulong value with its top bit set decodes
        // to a negative Java long; `<= 0` wrongly rejects that legitimate
        // token as unassigned. Only zero is unassigned.
        if (value == 0) {
            throw invalid(field);
        }
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank() || value.indexOf('\0') >= 0) {
            throw invalid(field);
        }
        return value;
    }

}
