package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.json.ZLinkFrameworkJsonProfile;

import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.util.List;

final class ZLinkServiceRuntimeRulesTest {
    @Test
    void runtimeTimingAndJsonMatchGeneratedRules() {
        assertEquals(
                List.of(
                        ServiceRecord.getDescriptor().getName(),
                        ZLinkServiceRuntimeRules.OWNER_LEASE_RENEW_INTERVAL.toMillis(),
                        ZLinkServiceRuntimeRules.OWNER_LEASE_TTL.toMillis(),
                        ZLinkServiceRuntimeRules.OWNER_LEASE_RENEW_TIMEOUT.toMillis(),
                        ZLinkServiceRuntimeRules.OWNER_LEASE_FENCING_MARGIN.toMillis()),
                tuple("owner-lease-timing-integrity"));
        assertEquals(
                ZLinkServiceRuntimeRules.CREATION_TERMINAL_RETENTION.toMillis(),
                tuple("actor-create-terminal-operation-integrity").get(3));
        assertEquals(
                List.of(
                        (long) ServiceRecord.BOUND_SESSION_REPLACED_FIELD_NUMBER,
                        ServiceRecord.getDescriptor()
                                .findFieldByNumber(
                                        ServiceRecord.BOUND_SESSION_REPLACED_FIELD_NUMBER)
                                .getJsonName(),
                        ZLinkServiceRuntimeRules.BOUND_SESSION_REPLACEMENT_CLOSE_DELAY.toMillis()),
                tuple("callback-terminal-then-fixed-100ms-delay-then-framework-close"));
        assertEquals(
                List.of(
                        ServiceRecord.getDescriptor().getName(),
                        ZLinkFrameworkJsonProfile.CONTENT_TYPE),
                tuple("framework-json-v1-integrity"));
    }

    private static List<?> tuple(String name) {
        return ServiceWireValidator.RUNTIME_RULES.stream()
                .filter(rule -> rule.name().equals(name))
                .findFirst()
                .orElseThrow()
                .tuple();
    }
}
