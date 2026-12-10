package systems.zlink.framework.locations.etcd;

import io.grpc.stub.StreamObserver;

import systems.zlink.framework.locations.contract.LocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;
import systems.zlink.framework.locations.contract.WriteResponseProxy;
import systems.zlink.framework.locations.etcd.internal.proto.etcdserverpb.Rpc.TxnResponse;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

class EtcdLocationProviderContractTest extends LocationProviderContract {
    @Override
    protected Fixture openLocation(Instant clock) throws Exception {
        String namespace = "spi-" + UUID.randomUUID();
        var clockKey = EtcdEncoding.key(namespace, 'c', com.google.protobuf.ByteString.EMPTY);
        long now = clock == null ? EtcdTestServer.INITIAL_STORE_NOW : clock.toEpochMilli();
        var server = new EtcdTestServer();
        WriteResponseProxy proxy;
        try {
            server.put(clockKey, EtcdTestServer.clockBytes(now));
            proxy = server.transportProxy();
        } catch (Exception | Error failure) {
            try (server) {
                throw failure;
            }
        }
        ZLinkEtcdLocationStore store;
        try {
            store =
                    new ZLinkEtcdLocationStore(
                            server.options()
                                    .setNamespace(namespace)
                                    .setEndpoints(List.of("http://127.0.0.1:" + proxy.port())));
        } catch (Exception | Error failure) {
            try (server;
                    proxy) {
                throw failure;
            }
        }
        return new Fixture() {
            @Override
            public ZLinkEtcdLocationStore store() {
                return store;
            }

            @Override
            public void advanceTo(Instant time) {
                server.put(clockKey, EtcdTestServer.clockBytes(time.toEpochMilli()));
            }

            @Override
            public WriteResponseHold holdWriteResponse() {
                var held = new CountDownLatch(1);
                var released = new CompletableFuture<Void>();
                server.txnFault =
                        (request, response) -> {
                            if (request.getSuccessList().stream()
                                    .noneMatch(
                                            op ->
                                                    op.hasRequestPut()
                                                            || op.hasRequestDeleteRange())) {
                                server.transact(request, response);
                                return;
                            }
                            server.transact(
                                    request,
                                    new StreamObserver<TxnResponse>() {
                                        @Override
                                        public void onNext(TxnResponse committed) {
                                            released.thenRun(
                                                    () -> {
                                                        response.onNext(committed);
                                                        response.onCompleted();
                                                    });
                                            held.countDown();
                                        }

                                        @Override
                                        public void onError(Throwable error) {
                                            response.onError(error);
                                        }

                                        @Override
                                        public void onCompleted() {}
                                    });
                        };
                return new WriteResponseHold() {
                    @Override
                    public void awaitHeld() throws InterruptedException {
                        if (!held.await(8, TimeUnit.SECONDS))
                            throw new AssertionError("The etcd fixture did not commit the write");
                    }

                    @Override
                    public void close() {
                        server.txnFault = null;
                        released.complete(null);
                    }
                };
            }

            @Override
            public void awaitTransportClosed() throws Exception {
                proxy.awaitConnectionClosed();
            }

            @Override
            public void close() throws Exception {
                try (server;
                        proxy;
                        store) {
                    // Close the provider before its server.
                }
            }
        };
    }
}
