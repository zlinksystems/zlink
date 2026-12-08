package systems.zlink.framework.runtime.internal.locations;

import java.util.ArrayList;
import java.util.HexFormat;

public final class ZLinkAggregateCommitTestFixture {
    private ZLinkAggregateCommitTestFixture() {}

    public static ZLinkAggregatePrepareRequest withPreparedAttempt(
            ZLinkAggregatePrepareRequest request, ZLinkAuthoritySnapshot source) {
        var relocation =
                ZLinkAuthorityRelocation.preparing(
                                source,
                                source,
                                request.aggregateId(),
                                HexFormat.of().formatHex(request.inventoryDigest()),
                                1)
                        .forPreparedTarget(
                                request.targetOwner(),
                                request.targetDescriptor().rid(),
                                request.targetDescriptorLifecycleGeneration(),
                                1);
        var participants = new ArrayList<>(request.participants());
        int index = request.representativeIndex();
        participants.set(index, participants.get(index).withRelocation(relocation));
        return new ZLinkAggregatePrepareRequest(
                request.aggregateId(),
                request.aggregateGeneration(),
                participants,
                request.inventoryDigest(),
                request.targetDescriptor(),
                request.targetDescriptorLifecycleGeneration(),
                request.capacityBundle(),
                request.targetOwner());
    }
}
