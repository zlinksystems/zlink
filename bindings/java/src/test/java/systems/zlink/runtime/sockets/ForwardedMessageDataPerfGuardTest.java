/* SPDX-License-Identifier: MPL-2.0 */
// #25 할당 회귀 guard. 스펙 계약 아님.
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.lang.reflect.Field;
import org.junit.jupiter.api.Test;
import systems.zlink.contracts.messaging.Message;

class ForwardedMessageDataPerfGuardTest {
    @Test
    void forwardingResolvesThePayloadAddressOnlyOnRead() throws Exception {
        Field cached = Message.class.getDeclaredField("cachedPayload");
        cached.setAccessible(true);
        ForwardedMessageDataContractTest.forward(
            request -> assertNull(cachedAddress(cached, request)),
            reply -> {
                assertNull(cachedAddress(cached, reply));
                reply.readIntLe(0);
                Object address = cachedAddress(cached, reply);
                assertNotNull(address);
                reply.readIntLe(0);
                assertSame(address, cachedAddress(cached, reply));
            });
    }

    private static Object cachedAddress(Field cached, Message message) {
        try {
            return cached.get(message);
        } catch (IllegalAccessException failure) {
            throw new AssertionError(failure);
        }
    }
}
