package systems.zlink.framework.runtime.internal.locations;

import java.util.Objects;

public record ZLinkAggregateParticipant(
        String authorityKey,
        long objectGeneration,
        long sourceAuthorityOwnerGeneration,
        String expectedStoreVersion,
        ZLinkAuthorityGenerationTransition ownerTransition,
        byte[] authorityPayload,
        byte[] membershipMutation,
        ZLinkAuthorityRelocation relocation,
        String casStoreVersion) {
    public ZLinkAggregateParticipant(
            String authorityKey,
            long objectGeneration,
            long sourceAuthorityOwnerGeneration,
            String expectedStoreVersion,
            ZLinkAuthorityGenerationTransition ownerTransition,
            byte[] authorityPayload,
            byte[] membershipMutation,
            ZLinkAuthorityRelocation relocation) {
        this(
                authorityKey,
                objectGeneration,
                sourceAuthorityOwnerGeneration,
                expectedStoreVersion,
                ownerTransition,
                authorityPayload,
                membershipMutation,
                relocation,
                expectedStoreVersion);
    }

    public ZLinkAggregateParticipant(
            String authorityKey,
            long objectGeneration,
            long sourceAuthorityOwnerGeneration,
            String expectedStoreVersion,
            ZLinkAuthorityGenerationTransition ownerTransition,
            byte[] authorityPayload,
            byte[] membershipMutation) {
        this(
                authorityKey,
                objectGeneration,
                sourceAuthorityOwnerGeneration,
                expectedStoreVersion,
                ownerTransition,
                authorityPayload,
                membershipMutation,
                null);
    }

    public ZLinkAggregateParticipant {
        Objects.requireNonNull(authorityKey, "authorityKey");
        if (objectGeneration <= 0 || sourceAuthorityOwnerGeneration <= 0) {
            throw new IllegalArgumentException(
                    "aggregate participant generations must be positive");
        }
        Objects.requireNonNull(expectedStoreVersion, "expectedStoreVersion");
        Objects.requireNonNull(casStoreVersion, "casStoreVersion");
        Objects.requireNonNull(ownerTransition, "ownerTransition");
        authorityPayload = Objects.requireNonNull(authorityPayload, "authorityPayload").clone();
        membershipMutation =
                Objects.requireNonNull(membershipMutation, "membershipMutation").clone();
    }

    public ZLinkAggregateParticipant withRelocation(ZLinkAuthorityRelocation value) {
        return new ZLinkAggregateParticipant(
                authorityKey,
                objectGeneration,
                sourceAuthorityOwnerGeneration,
                expectedStoreVersion,
                ownerTransition,
                authorityPayload,
                membershipMutation,
                value,
                casStoreVersion);
    }

    @Override
    public byte[] authorityPayload() {
        return authorityPayload.clone();
    }

    @Override
    public byte[] membershipMutation() {
        return membershipMutation.clone();
    }
}
