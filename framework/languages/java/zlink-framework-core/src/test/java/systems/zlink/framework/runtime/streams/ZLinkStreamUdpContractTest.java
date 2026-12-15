package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.actors.ZLinkActorRequestCall;
import systems.zlink.framework.actors.ZLinkBoundSessionSendCall;
import systems.zlink.framework.configuration.ZLinkConnectTokenVerificationOptions;
import systems.zlink.framework.configuration.ZLinkStreamNodeBuilder;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.streams.ZLinkSessionReplyCall;
import systems.zlink.framework.streams.ZLinkSessionSendCall;

import java.util.Arrays;
import java.util.OptionalLong;

class ZLinkStreamUdpContractTest {
    @Test
    void udpListenerRequiresSecureFallbackAndValidTokenSettings() {
        assertDoesNotThrow(() -> node("udp://127.0.0.1:0", "tls://127.0.0.1:443", true).validate());
        assertDoesNotThrow(() -> node("udp://*:0", "wss://127.0.0.1:443/game", true).validate());
        for (String fallback :
                new String[] {
                    null,
                    "tcp://127.0.0.1:443",
                    "ws://host:80",
                    "tls://host:0",
                    "wss://host",
                    "wss://host:65536"
                }) {
            assertThrows(
                    ZLinkConfigurationException.class,
                    () -> node("udp://127.0.0.1:0", fallback, true).validate());
        }
        assertThrows(
                ZLinkConfigurationException.class,
                () -> node("udp://127.0.0.1", "tls://host:443", true).validate());
        assertThrows(
                ZLinkConfigurationException.class,
                () -> node("udp://127.0.0.1:0", "tls://host:443", false).validate());
        assertThrows(
                ZLinkConfigurationException.class,
                () -> node("tcp://127.0.0.1:0", "tls://host:443", true).validate());
    }

    @Test
    void onlyUdpRegistrationRequiresTlsServerConfiguration() {
        for (String fallback : new String[] {"tls://host:443", "wss://host:443/game"}) {
            var options = node("udp://127.0.0.1:0", fallback, true, false);
            var failure = assertThrows(ZLinkConfigurationException.class, options::validate);
            assertEquals(
                    "STREAM TLS endpoint requires certificate and private key",
                    failure.getMessage());
        }
        for (String endpoint : new String[] {"tls://127.0.0.1:0", "wss://127.0.0.1:0/game"}) {
            assertDoesNotThrow(() -> node(endpoint, null, false, false).validate());
        }
    }

    @Test
    void tokenKeyDoesNotAppearInInvalidUdpConfigurationDiagnostics() {
        byte[] key = new byte[31];
        Arrays.fill(key, (byte) 76);
        var tokens =
                new ZLinkConnectTokenVerificationOptions(
                        true, key, null, OptionalLong.of(-1), ConnectTokenFixture.SPOT);
        var options = new DefaultZLinkFrameworkOptions();
        options.addStreamNode("udp")
                .bind("udp://127.0.0.1:0")
                .setFallbackEndpoint("tls://127.0.0.1:443")
                .registerSession(ConnectTokenFixture.Session.class)
                .authenticationPacketName("Login")
                .connectTokenVerification(tokens);
        var failure = assertThrows(ZLinkConfigurationException.class, options::validate);
        assertFalse(failure.getMessage().contains(Arrays.toString(key)));
        assertFalse(tokens.toString().contains(Arrays.toString(key)));
    }

    private static DefaultZLinkFrameworkOptions node(
            String endpoint, String fallback, boolean enableTokens) {
        return node(endpoint, fallback, enableTokens, true);
    }

    private static DefaultZLinkFrameworkOptions node(
            String endpoint, String fallback, boolean enableTokens, boolean tls) {
        var options = new DefaultZLinkFrameworkOptions();
        var builder =
                options.addStreamNode("udp")
                        .bind(endpoint)
                        .registerSession(ConnectTokenFixture.Session.class)
                        .authenticationPacketName("Login");
        if (enableTokens) {
            builder.connectTokenVerification(
                    new ZLinkConnectTokenVerificationOptions(
                            true,
                            new byte[32],
                            null,
                            OptionalLong.of(-1),
                            ConnectTokenFixture.SPOT));
        }
        if (fallback != null) builder.setFallbackEndpoint(fallback);
        if (tls) builder.setTlsServer("certificate.pem", "key.pem");
        return options;
    }

    @Test
    void udpOnlyChangesSendAndListenerBuilders() throws Exception {
        assertEquals(
                ZLinkStreamNodeBuilder.class,
                ZLinkStreamNodeBuilder.class
                        .getMethod("setFallbackEndpoint", String.class)
                        .getReturnType());
        assertEquals(
                ZLinkSessionSendCall.class,
                ZLinkSessionSendCall.class.getMethod("unreliable", int.class).getReturnType());
        assertEquals(
                ZLinkBoundSessionSendCall.class,
                ZLinkBoundSessionSendCall.class.getMethod("unreliable", int.class).getReturnType());
        assertThrows(
                NoSuchMethodException.class,
                () -> ZLinkSessionReplyCall.class.getMethod("unreliable", int.class));
        assertThrows(
                NoSuchMethodException.class,
                () -> ZLinkActorRequestCall.class.getMethod("unreliable", int.class));
    }
}
