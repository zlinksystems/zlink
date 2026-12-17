package systems.zlink.stream.connector;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Owns the ordered frame writes of the admitted connection. */
final class ZLinkStreamSendChain {
    private final Object lock = new Object();
    //  The write in progress is not in the queue.
    // Reliable writes have unique keys. Pending unreliable writes share their channel key.
    private final LinkedHashMap<Object, Write> queue = new LinkedHashMap<>();
    private Write active;
    private boolean pumping;

    CompletableFuture<Void> enqueue(Supplier<CompletionStage<Void>> write) {
        CompletableFuture<Void> publication = enqueueDeferred(null, write, ignored -> {});
        pump();
        return publication;
    }

    CompletableFuture<Void> enqueueDeferred(
            ZLinkStreamTransportConnection owner,
            Supplier<CompletionStage<Void>> write,
            Consumer<Throwable> writeFailure) {
        Write operation = new Write(owner, write, writeFailure);
        synchronized (lock) {
            queue.put(operation, operation);
        }
        return operation.publication;
    }

    CompletableFuture<Void> enqueueUnreliable(
            ZLinkStreamTransportConnection owner,
            int channel,
            Supplier<CompletionStage<Void>> write,
            Consumer<Throwable> writeFailure) {
        synchronized (lock) {
            queue.put(channel, new Write(owner, write, writeFailure));
        }
        return CompletableFuture.completedFuture(null);
    }

    private boolean cancelWrite(Write operation, BooleanSupplier complete) {
        synchronized (lock) {
            if (queue.remove(operation) != null) {
                operation.writeFailure = null;
            }
            operation.write = null;
        }
        return complete.getAsBoolean();
    }

    /**
     * Fails the writes of the connection that ended - the ones not yet written and the one being
     * written - with {@code Disconnected}. A null owner resets the queue on connector close. The
     * transport closes before this runs.
     */
    void reset(ZLinkStreamTransportConnection owner) {
        List<Write> abandoned = new ArrayList<>();
        synchronized (lock) {
            queue.values()
                    .removeIf(
                            write -> {
                                if (owner != null && write.owner != owner) {
                                    return false;
                                }
                                abandoned.add(write);
                                return true;
                            });
            if (active != null && (owner == null || active.owner == owner)) {
                abandoned.add(active);
                active = null;
            }
            abandoned.forEach(
                    write -> {
                        write.write = null;
                        write.writeFailure = null;
                    });
        }
        ZLinkStreamException disconnected =
                ZLinkStreamException.disconnected("connection ended before frame write completed");
        abandoned.forEach(write -> write.publication.completeExceptionally(disconnected));
        pump();
    }

    void pump() {
        synchronized (lock) {
            if (pumping) {
                return;
            }
            pumping = true;
        }
        while (true) {
            Write next;
            Supplier<CompletionStage<Void>> write;
            synchronized (lock) {
                if (active != null) {
                    pumping = false;
                    return;
                }
                var first = queue.pollFirstEntry();
                if (first == null) {
                    pumping = false;
                    return;
                }
                next = first.getValue();
                active = next;
                write = next.write;
                next.write = null;
            }
            try {
                CompletionStage<Void> publication = write.get();
                publication.whenComplete((ignored, failure) -> finish(next, failure));
            } catch (Throwable failure) {
                finish(next, failure);
            }
            synchronized (lock) {
                if (active == next) {
                    pumping = false;
                    return;
                }
            }
        }
    }

    private void finish(Write operation, Throwable failure) {
        boolean startNext;
        Consumer<Throwable> writeFailure;
        synchronized (lock) {
            if (active != operation) {
                return;
            }
            active = null;
            writeFailure = operation.writeFailure;
            operation.writeFailure = null;
            startNext = !pumping;
        }
        if (failure == null) {
            operation.publication.complete(null);
        } else {
            operation.publication.completeExceptionally(failure);
            writeFailure.accept(failure);
        }
        if (startNext) {
            pump();
        }
    }

    private final class Write {
        private final ZLinkStreamTransportConnection owner;
        private Supplier<CompletionStage<Void>> write;
        private final CompletableFuture<Void> publication =
                new CompletableFuture<>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        return cancelWrite(Write.this, () -> super.cancel(mayInterruptIfRunning));
                    }
                };
        private Consumer<Throwable> writeFailure;

        private Write(
                ZLinkStreamTransportConnection owner,
                Supplier<CompletionStage<Void>> write,
                Consumer<Throwable> writeFailure) {
            this.owner = owner;
            this.write = write;
            this.writeFailure = writeFailure;
        }
    }
}
