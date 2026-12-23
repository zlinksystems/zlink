package systems.zlink.framework.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import java.time.Duration;

final class HostTest {
    @Test
    void springShutdownUsesFrameworkTerminationDeadline() throws Exception {
        assertEquals(
                Duration.ofSeconds(30),
                systems.zlink.framework.spring.internal.runtime.ZLinkFrameworkLifecycleTestAccess
                        .springShutdownDrainDeadline());
    }
}
