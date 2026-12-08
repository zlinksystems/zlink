package systems.zlink.stream.connector;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ZLinkWebSocketTransportConnection
        implements ZLinkStreamTransportConnection, WebSocket.Listener {
    private final CompletableFuture<ZLinkWebSocketTransportConnection> opened =
            new CompletableFuture<>();
    private final Queue<ZLinkStreamWireProtocol.Frame> frames = new ArrayDeque<>();
    private final Queue<CompletableFuture<ZLinkStreamWireProtocol.Frame>> waiters =
            new ArrayDeque<>();
    private volatile WebSocket webSocket;
    private volatile Throwable failure;
    //  The parts of the message being received. Only the listener thread
    //  touches it: the JDK delivers one onBinary call at a time.
    private final ByteArrayOutputStream message = new ByteArrayOutputStream();

    static CompletionStage<ZLinkWebSocketTransportConnection> connectStage(
            HttpClient client, URI endpoint) {
        ZLinkWebSocketTransportConnection connection =
                new ZLinkWebSocketTransportConnection();
        CompletableFuture<WebSocket> opening =
                client.newWebSocketBuilder().buildAsync(endpoint, connection);
        connection.opened.whenComplete(
                (opened, failure) -> {
                    if (failure != null) {
                        opening.cancel(true);
                        connection.close();
                    }
                });
        opening.whenComplete(
                (socket, ex) -> {
                    if (ex != null) {
                        connection.fail(ex);
                    }
                });
        return connection.opened;
    }

    @Override
    public void onOpen(WebSocket socket) {
        webSocket = socket;
        if (!opened.complete(this)) {
            socket.abort();
            return;
        }
        WebSocket.Listener.super.onOpen(socket);
    }

    /** Collects WebSocket message fragments before decoding the complete message. */
    @Override
    public CompletionStage<?> onBinary(WebSocket socket, ByteBuffer data, boolean last) {
        if (failure == null) {
            byte[] part = new byte[data.remaining()];
            data.get(part);
            message.writeBytes(part);
            if (last) {
                byte[] frame = message.toByteArray();
                message.reset();
                try {
                    enqueue(ZLinkStreamWireProtocol.decodeFrame(frame));
                } catch (RuntimeException ex) {
                    fail(ex);
                }
            }
        }
        socket.request(1);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<?> onClose(WebSocket socket, int statusCode, String reason) {
        fail(new EOFException("websocket closed"));
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public void onError(WebSocket socket, Throwable error) {
        fail(error);
    }

    @Override
    public CompletionStage<ZLinkStreamWireProtocol.Frame> readFrameAsync() {
        synchronized (this) {
            if (!frames.isEmpty()) {
                return CompletableFuture.completedFuture(frames.remove());
            }
            if (failure != null) {
                return CompletableFuture.failedFuture(failure);
            }
            CompletableFuture<ZLinkStreamWireProtocol.Frame> waiter = new CompletableFuture<>();
            waiters.add(waiter);
            return waiter;
        }
    }

    @Override
    public CompletionStage<Void> writeAsync(byte[] frame) {
        WebSocket current = webSocket;
        if (current == null) {
            return CompletableFuture.failedFuture(
                    ZLinkStreamException.disconnected("websocket is not connected"));
        }
        return current.sendBinary(ByteBuffer.wrap(frame), true).thenApply(ignored -> null);
    }

    @Override
    public boolean isOpen() {
        WebSocket current = webSocket;
        return current != null && !current.isInputClosed() && !current.isOutputClosed();
    }

    @Override
    public void close() {
        WebSocket current = webSocket;
        if (current != null) {
            current.abort();
        }
        fail(new EOFException("websocket closed"));
    }

    private void enqueue(ZLinkStreamWireProtocol.Frame frame) {
        CompletableFuture<ZLinkStreamWireProtocol.Frame> waiter;
        synchronized (this) {
            waiter = waiters.poll();
            if (waiter == null) {
                frames.add(frame);
                return;
            }
        }
        waiter.complete(frame);
    }

    private void fail(Throwable ex) {
        Queue<CompletableFuture<ZLinkStreamWireProtocol.Frame>> pending;
        synchronized (this) {
            if (failure == null) {
                failure = ex;
            }
            pending = new ArrayDeque<>(waiters);
            waiters.clear();
        }
        //  Every future is completed outside the monitor, as the TLS
        //  transport does. Completing the connect future inside it would run
        //  the lifecycle continuation and the application connect() code
        //  while this monitor is held, and onBinary and readFrameAsync need
        //  that same monitor to take a frame in.
        opened.completeExceptionally(ex);
        for (CompletableFuture<ZLinkStreamWireProtocol.Frame> waiter : pending) {
            waiter.completeExceptionally(ex);
        }
    }
}
