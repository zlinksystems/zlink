package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMissingCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreMutation;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreVersion;
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

/** Builds the authority commit and its accepted reply rows within one Store batch. */
public final class ZLinkAggregateCommitBatch {
    private ZLinkAggregateCommitBatch() {}

    public static ZLinkStoreVersionCondition markerCondition(
            ZLinkAggregateFence fence, ZLinkStoreVersion version) {
        return new ZLinkStoreVersionCondition(
                ZLinkProviderAuthorityRepository.aggregateKey(fence), version);
    }

    public static ZLinkStoreWriteRequest create(
            ZLinkAggregateFence fence,
            ZLinkAggregatePrepareRequest request,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            List<ZLinkStoreCondition> authorityConditions,
            IntFunction<ZLinkPlacementAllocation> allocationAt) {
        var conditions = new ArrayList<>(authorityConditions);
        var mutations = ZLinkCapacityCounters.aggregateCommit(request, allocationAt);
        mutations.add(
                new ZLinkStorePut(
                        ZLinkProviderAuthorityRepository.aggregateKey(fence),
                        ZLinkProviderAuthorityRepository.encodeAggregate(
                                ZLinkProviderAuthorityRepository.AGGREGATE_COMMITTED, request),
                        null));
        appendReplyRows(
                fence.aggregateId(),
                request.targetOwner(),
                request.participants().stream()
                        .map(ZLinkAggregateParticipant::authorityKey)
                        .collect(Collectors.toSet()),
                acceptedReplies,
                conditions,
                mutations);
        var batch = new ZLinkStoreWriteRequest(conditions, mutations);
        if (ZLinkLocationStoreLimits.batchLimit(batch)
                != ZLinkLocationStoreLimits.BatchLimit.WITHIN_LIMITS) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                    "Relocation commit exceeds the Location Store batch bounds.");
        }
        return batch;
    }

    /**
     * Adds one missing-row condition and one put per accepted reply row. The only place that checks
     * the rows against the commit's relocation id, target owner and participants.
     */
    public static void appendReplyRows(
            UUID relocationId,
            ZLinkLocationOwnerToken writer,
            Set<String> participantKeys,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            List<ZLinkStoreCondition> conditions,
            List<ZLinkStoreMutation> mutations) {
        var replyKeys = new HashSet<ZLinkStoreKey>();
        for (var row : acceptedReplies) {
            var key = row.key();
            if (!row.relocationId().equals(relocationId)
                    || row.state() != ZLinkRelocationReplyRow.State.ACCEPTED
                    || !row.writer().equals(writer)
                    || !participantKeys.contains(row.objectKey())
                    || !replyKeys.add(key)) {
                throw new ZLinkAggregateRelocationCoordinator.RelocationDataLostException(
                        "Accepted relocation reply does not match the commit fence.");
            }
            conditions.add(new ZLinkStoreMissingCondition(key));
            mutations.add(new ZLinkStorePut(key, row.encode(), row.retention()));
        }
    }
}
