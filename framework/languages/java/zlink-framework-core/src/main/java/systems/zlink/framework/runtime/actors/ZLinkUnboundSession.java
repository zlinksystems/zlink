package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.actors.ZLinkBoundSession;
import systems.zlink.framework.actors.ZLinkBoundSessionSendCall;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Reports bound push failures at the terminal while the Actor has no binding. */
final class ZLinkUnboundSession implements ZLinkBoundSession {
    private final ZLinkActorContextState state;

    ZLinkUnboundSession(ZLinkActorContextState state) {
        this.state = state;
    }

    @Override
    public ZLinkBoundSessionSendCall send(Object message) {
        return new UnboundSendCall(state);
    }

    @Override
    public CompletionStage<Void> disconnect() {
        return CompletableFuture.failedFuture(failure(state.actorId()));
    }

    private static ZLinkFrameworkException failure(String actorId) {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                "actor has no bound session: " + actorId);
    }

    private record UnboundSendCall(ZLinkActorContextState state)
            implements ZLinkBoundSessionSendCall {
        @Override
        public ZLinkBoundSessionSendCall metadata(String key, String value) {
            return this;
        }

        @Override
        public ZLinkBoundSessionSendCall unreliable(int channel) {
            ZLinkOneWayCalls.validateUnreliableChannel(channel);
            return this;
        }

        @Override
        public CompletionStage<Void> submit() {
            var destroyed = state.boundPushDestroyFailure();
            return CompletableFuture.failedFuture(
                    destroyed == null ? failure(state.actorId()) : destroyed);
        }
    }
}
