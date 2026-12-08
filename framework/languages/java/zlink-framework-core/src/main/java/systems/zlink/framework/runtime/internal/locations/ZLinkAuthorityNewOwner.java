package systems.zlink.framework.runtime.internal.locations;

import java.util.List;

/** Cutover of a prepared standalone Actor. The expected StoreVersion fences the exact attempt. */
public record ZLinkAuthorityNewOwner(
        ZLinkAuthorityRelocation prepared,
        ZLinkLocationOwnerToken targetOwner,
        ZLinkMeshNodeDescriptorKey targetDescriptor,
        long targetDescriptorLifecycleGeneration,
        byte[] payload,
        List<ZLinkRelocationReplyRow> acceptedReplies)
        implements ZLinkAuthorityMutation {
    public ZLinkAuthorityNewOwner {
        payload = payload.clone();
        acceptedReplies = List.copyOf(acceptedReplies);
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    public boolean matches(ZLinkAuthoritySnapshot current) {
        var relocation = current.relocation();
        return current.isMarkerlessActor()
                && relocation != null
                && relocation.prepared()
                && relocation.matchesPrepared(prepared);
    }
}
