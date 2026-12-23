package systems.zlink.framework.locations.etcd;

import io.grpc.stub.StreamObserver;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locations.contract.LocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;
import systems.zlink.framework.locations.etcd.internal.proto.etcdserverpb.Rpc.TxnResponse;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

final class EtcdLocationProviderContractTest extends LocationProviderContract {
    private Duration operationTimeout = Duration.ofSeconds(5);

    // The Store reports the held response as lost when its operation timeout ends.
    @Test
    @Override
    protected void unknownCommitReconstruction() throws Exception {
        operationTimeout = Duration.ofMillis(500);
        super.unknownCommitReconstruction();
    }

    @Override
    protected Fixture openLocation() throws Exception {
        var server = new EtcdTestServer();
        var store =
                new ZLinkEtcdLocationStore(server.options().setOperationTimeout(operationTimeout));
        return new Fixture() {
            @Override
            public ZLinkEtcdLocationStore store() {
                return store;
            }

            @Override
            public void advanceTo(Instant time) {
                server.clock(time.toEpochMilli());
            }

            @Override
            public WriteResponseHold holdWriteResponse() {
                var held = new CountDownLatch(1);
                var intercepted = new AtomicBoolean();
                server.txnFault =
                        (request, out) -> {
                            if (!ZLinkEtcdProviderTest.applying(request)
                                    || !intercepted.compareAndSet(false, true)) {
                                server.transact(request, out);
                                return;
                            }
                            server.transact(
                                    request,
                                    new StreamObserver<TxnResponse>() {
                                        @Override
                                        public void onNext(TxnResponse response) {}

                                        @Override
                                        public void onError(Throwable error) {
                                            out.onError(error);
                                            held.countDown();
                                        }

                                        @Override
                                        public void onCompleted() {
                                            held.countDown();
                                        }
                                    });
                        };
                return new WriteResponseHold() {
                    @Override
                    public void awaitHeld() throws InterruptedException {
                        if (!held.await(5, TimeUnit.SECONDS))
                            throw new AssertionError("The committed reply was not held");
                    }

                    @Override
                    public void close() {
                        server.txnFault = null;
                    }
                };
            }

            @Override
            public void close() throws Exception {
                try (server;
                        store) {}
            }
        };
    }
}
