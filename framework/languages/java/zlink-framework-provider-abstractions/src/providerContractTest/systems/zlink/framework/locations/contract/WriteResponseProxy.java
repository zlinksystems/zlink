package systems.zlink.framework.locations.contract;

import static systems.zlink.framework.locations.contract.StoreTestTransport.WAIT_SECONDS;

import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

/**
 * Loopback proxy that holds PostgreSQL COMMIT replies or Redis replies after the Store fixture
 * connects and completes its setup.
 */
public final class WriteResponseProxy implements AutoCloseable {
    private final ServerSocket listener;
    private final StoreTestTransport transport = new StoreTestTransport();
    private final Set<Socket> sockets = new HashSet<>();
    private final Thread acceptor;
    private volatile Hold hold;

    @FunctionalInterface
    public interface ForwardRequest {
        void copy(InputStream input, OutputStream output) throws IOException;
    }

    public WriteResponseProxy(String host, int port, boolean postgresql) throws IOException {
        this(host, port, postgresql, InputStream::transferTo);
    }

    public WriteResponseProxy(String host, int port, boolean postgresql, ForwardRequest requests)
            throws IOException {
        listener = new ServerSocket(0, 0, InetAddress.getByName("127.0.0.1"));
        var target = new InetSocketAddress(host, port);
        acceptor = Thread.startVirtualThread(() -> accept(target, postgresql, requests));
    }

    public int port() {
        return listener.getLocalPort();
    }

    public WriteResponseHold holdWriteResponse() {
        return holdWriteResponse(
                cause ->
                        cause instanceof SocketTimeoutException
                                || cause instanceof TimeoutException);
    }

    public WriteResponseHold holdWriteResponse(Predicate<Throwable> deadlineFailure) {
        var next = new Hold(deadlineFailure);
        hold = next;
        return next;
    }

    public void awaitConnectionClosed() throws IOException, InterruptedException {
        synchronized (sockets) {
            listener.close();
        }
        transport.awaitClosed();
    }

    private void accept(InetSocketAddress target, boolean postgresql, ForwardRequest requests) {
        while (!listener.isClosed()) {
            try {
                var client = listener.accept();
                synchronized (sockets) {
                    if (listener.isClosed()) {
                        client.close();
                        return;
                    }
                    var server = new Socket();
                    sockets.add(client);
                    sockets.add(server);
                    transport.opened();
                    Thread.startVirtualThread(
                            () -> forward(client, server, target, postgresql, requests));
                }
            } catch (IOException disconnected) {
                if (!listener.isClosed()) throw new java.io.UncheckedIOException(disconnected);
            }
        }
    }

    private void forward(
            Socket client,
            Socket server,
            InetSocketAddress target,
            boolean postgresql,
            ForwardRequest requests) {
        CompletableFuture<Void> requestForwarding = null;
        try (client;
                server) {
            server.connect(target);
            client.setTcpNoDelay(true);
            server.setTcpNoDelay(true);
            requestForwarding =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    requests.copy(
                                            client.getInputStream(), server.getOutputStream());
                                } catch (IOException disconnected) {
                                    // The Store may close its side at its deadline.
                                } finally {
                                    closeSocket(server);
                                }
                            },
                            Thread::startVirtualThread);
            var input = new DataInputStream(server.getInputStream());
            var output = new DataOutputStream(new BufferedOutputStream(client.getOutputStream()));
            if (postgresql) {
                for (int type; (type = input.read()) >= 0; ) {
                    int length = input.readInt();
                    byte[] body = input.readNBytes(length - Integer.BYTES);
                    if (type == 'C'
                            && new String(body, StandardCharsets.US_ASCII).equals("COMMIT\0"))
                        pause();
                    output.writeByte(type);
                    output.writeInt(length);
                    output.write(body);
                    output.flush();
                }
            } else {
                byte[] buffer = new byte[8192];
                for (int count; (count = input.read(buffer)) >= 0; ) {
                    pause();
                    output.write(buffer, 0, count);
                    output.flush();
                }
            }
        } catch (IOException disconnected) {
            // Closing either end terminates this forwarding pair.
        } catch (InterruptedException interruption) {
            Thread.currentThread().interrupt();
        } finally {
            try {
                if (requestForwarding != null) requestForwarding.join();
            } finally {
                synchronized (sockets) {
                    sockets.remove(client);
                    sockets.remove(server);
                    transport.closed();
                }
            }
        }
    }

    private void pause() throws InterruptedException {
        var current = hold;
        if (current != null) {
            current.received.countDown();
            current.release.await();
        }
    }

    private final class Hold implements WriteResponseHold {
        private final Predicate<Throwable> deadlineFailure;

        Hold(Predicate<Throwable> deadlineFailure) {
            this.deadlineFailure = deadlineFailure;
        }

        @Override
        public boolean isDeadlineFailure(Throwable failure) {
            return deadlineFailure.test(failure);
        }

        private final CountDownLatch received = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        @Override
        public void awaitHeld() throws InterruptedException {
            if (!received.await(WAIT_SECONDS, TimeUnit.SECONDS))
                throw new AssertionError(
                        "The server's write response did not reach the test proxy");
        }

        @Override
        public void close() {
            hold = null;
            release.countDown();
        }
    }

    private void closeSocket(Socket socket) {
        try {
            socket.close();
        } catch (IOException disconnected) {
            // The proxy is already closing.
        }
    }

    @Override
    public void close() throws IOException, InterruptedException {
        synchronized (sockets) {
            listener.close();
            var current = hold;
            if (current != null) current.close();
            sockets.forEach(this::closeSocket);
        }
        acceptor.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
        if (acceptor.isAlive()) throw new AssertionError("The test proxy did not stop accepting");
    }
}
