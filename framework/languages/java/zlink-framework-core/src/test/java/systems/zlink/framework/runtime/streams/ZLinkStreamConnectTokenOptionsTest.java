package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.configuration.ZLinkConnectTokenVerificationOptions;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.streams.ZLinkConnectTokenClaims;
import systems.zlink.framework.streams.ZLinkSessionContext;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

final class ZLinkStreamConnectTokenOptionsTest {
    @Test
    void startupRejectsMissingOrInvalidVerificationSettings() {
        byte[] key = key((byte) 1);
        for (var invalid :
                List.of(
                        options(null, null, SPOT),
                        options(new byte[31], null, SPOT),
                        options(key, new byte[31], SPOT),
                        options(key, null, null),
                        options(key, null, "localhost:40001"),
                        options(key, null, "127.0.0.1:0"),
                        options(key, null, "127.0.0.1:040001"),
                        options(key, null, "[2001:0DB8:0:0:0:0:0:1]:40001"),
                        options(key, null, "[fe80::1%1]:7000"),
                        new ZLinkConnectTokenVerificationOptions(
                                true, key, null, OptionalLong.empty(), SPOT))) {
            var error =
                    assertThrows(
                            ZLinkConfigurationException.class,
                            () -> registration(invalid, "Login").validate());
            assertTrue(error.getMessage().contains("invalid connect token verification settings"));
        }
        assertThrows(
                ZLinkConfigurationException.class,
                () -> registration(options(key, null, SPOT), null).validate());
        assertThrows(
                ZLinkConfigurationException.class,
                () -> registration(options(key, null, SPOT), " ").validate());
        assertDoesNotThrow(() -> registration(options(key, null, SPOT), "Login").validate());
        assertDoesNotThrow(
                () -> registration(options(key, null, "[2001:db8::1]:40001"), "Login").validate());
        var disabled =
                new ZLinkConnectTokenVerificationOptions(
                        false, null, null, OptionalLong.empty(), null);
        assertDoesNotThrow(() -> registration(disabled, null).validate());
    }

    @Test
    void legacyContextUsesDefaultDisabledVerifier() {
        var context =
                (ZLinkSessionContext)
                        Proxy.newProxyInstance(
                                ZLinkSessionContext.class.getClassLoader(),
                                new Class<?>[] {ZLinkSessionContext.class},
                                (receiver, method, args) ->
                                        InvocationHandler.invokeDefault(receiver, method, args));
        assertTrue(context.connectTokens().tryVerify(new byte[2048], CLIENT).isEmpty());
        var unconfigured =
                context(null, "unconfigured", CompletableFuture.completedFuture(null), flow());
        assertTrue(unconfigured.connectTokens().tryVerify(new byte[2048], CLIENT).isEmpty());
    }

    @Test
    void optionKeysAndClaimsDataAreCopied() {
        byte[] current = key((byte) 1);
        byte[] previous = key((byte) 2);
        var options = options(current, previous, SPOT);
        var claims = new ZLinkConnectTokenClaims(CLIENT, SPOT, Instant.EPOCH, previous);
        current[0] = 9;
        previous[0] = 9;
        options.key()[0] = 8;
        options.previousKey()[0] = 8;
        claims.applicationData()[0] = 8;
        assertEquals(1, options.key()[0]);
        assertEquals(2, options.previousKey()[0]);
        assertEquals(2, claims.applicationData()[0]);
        assertFalse(options.toString().contains(SPOT));
    }

    private static DefaultZLinkFrameworkOptions registration(
            ZLinkConnectTokenVerificationOptions options, String packet) {
        var registration = new DefaultZLinkFrameworkOptions();
        registration
                .addStreamNode("test-stream")
                .bind(0)
                .registerSession(Session.class)
                .authenticationPacketName(packet)
                .connectTokenVerification(options);
        return registration;
    }
}
