package systems.zlink.framework.runtime.host;

import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.await;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.awaitCondition;

import org.junit.jupiter.api.Test;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Hosts;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Kind;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

final class ZLinkHostCloseOrderTest {
    @Test
    void directCloseFollowsHostRelocationSection14() throws Exception {
        checkOrder(true);
    }

    @Test
    void directCloseControl() throws Exception {
        checkOrder(false);
    }

    private void checkOrder(boolean relocate) throws Exception {
        try (var hosts = new Hosts()) {
            var id = hosts.createOnSource(Kind.ACTOR, "source", "");
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(hosts.source);
            var lane = await(actors.actorRelocationLaneAsync(id));
            var entered = new CompletableFuture<Void>();
            var start = new CompletableFuture<Void>();
            var closing = new CompletableFuture<CompletionStage<Void>>();
            var rescue = new CompletableFuture<Void>();
            var turn = actors.submitActorDispatch(id, () -> {
                entered.complete(null);
                return start.thenCompose(ignored -> {
                    var closed = hosts.source.closeAsync(Duration.ofSeconds(30));
                    closing.complete(closed);
                    return closed.toCompletableFuture().applyToEither(rescue, done -> done);
                });
            });
            try {
                await(entered);
                long next = ZLinkSerialExecutionQueueTestAccess.nextSequence(lane);
                var move = relocate ? hosts.relocate(Duration.ofSeconds(30)) : CompletableFuture.completedFuture(null);
                if (relocate) awaitCondition(() -> ZLinkSerialExecutionQueueTestAccess.nextSequence(lane) > next);
                start.complete(null);
                await(closing).toCompletableFuture().get(5, TimeUnit.SECONDS);
                await(turn);
                await(move);
            } finally {
                rescue.complete(null);
                start.complete(null);
            }
        }
    }
}
