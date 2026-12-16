package systems.zlink.framework.runtime.internal.relocation;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Framework-private access to the serial queue's two-phase relocation terminal. The public queue
 * contract keeps its existing commit signature; relocation owners use this scope to delay source
 * release until target ACK.
 */
public final class ZLinkRetainedSerialQueueCommit {
    private static final ThreadLocal<Capture> CURRENT = new ThreadLocal<>();

    private ZLinkRetainedSerialQueueCommit() {}

    public static CompletionStage<Optional<Commit>> retain(
            ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal) {
        Objects.requireNonNull(queue, "queue");
        return queue.underSharedSpotGateAsync(() -> retainOnGate(queue, seal));
    }

    private static Optional<Commit> retainOnGate(
            ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal) {
        if (CURRENT.get() != null) {
            throw new IllegalStateException("nested retained serial queue commit is not supported");
        }
        Capture capture = new Capture();
        CURRENT.set(capture);
        Optional<List<ZLinkQueuedWireRecord>> records;
        try {
            records = ZLinkSpotCloseCallAccess.commitRelocationOnGate(queue, seal);
        } finally {
            CURRENT.remove();
        }
        if (records.isEmpty()) {
            if (capture.owner != null) {
                throw new IllegalStateException(
                        "serial queue published a retained terminal without records");
            }
            return Optional.empty();
        }
        if (capture.owner == null || capture.records != records.orElseThrow()) {
            throw new IllegalStateException("serial queue did not publish its retained terminal");
        }
        return Optional.of(new Commit(records.orElseThrow(), capture.owner));
    }

    /** Called only by {@link ZLinkSerialExecutionQueue#commitRelocation}. */
    public static boolean capture(List<ZLinkQueuedWireRecord> records, Owner owner) {
        Capture current = CURRENT.get();
        if (current == null) {
            return false;
        }
        if (current.owner != null) {
            throw new IllegalStateException("serial queue retained terminal was published twice");
        }
        current.records = Objects.requireNonNull(records, "records");
        current.owner = Objects.requireNonNull(owner, "owner");
        return true;
    }

    /** Framework-private retained owner implemented by the serial queue. */
    public interface Owner {
        Object monitor();

        ZLinkSerialExecutionQueue.SharedSpotGate gate();

        Cut cut();

        boolean matches(Cut cut);

        void establish(Cut cut);

        void finish(Cut cut);

        boolean canAbort();

        void abort();

        void complete();
    }

    public static final class Cut {
        private final Object owner;
        private final long epoch;
        private final List<ZLinkQueuedWireRecord> records;

        private Cut(Object owner, long epoch, List<ZLinkQueuedWireRecord> records) {
            this.owner = Objects.requireNonNull(owner, "owner");
            if (epoch < 0) {
                throw new IllegalArgumentException("retained queue cut epoch must be non-negative");
            }
            this.epoch = epoch;
            this.records = List.copyOf(records);
        }

        public List<ZLinkQueuedWireRecord> records() {
            return records;
        }

        public boolean belongsTo(Object expectedOwner) {
            return owner == expectedOwner;
        }

        public long epoch() {
            return epoch;
        }
    }

    public static Cut cut(Object owner, long epoch, List<ZLinkQueuedWireRecord> records) {
        return new Cut(owner, epoch, records);
    }

    public static final class Commit {
        private final List<ZLinkQueuedWireRecord> records;
        private final Owner owner;

        private Commit(List<ZLinkQueuedWireRecord> records, Owner owner) {
            this.records = List.copyOf(records);
            this.owner = owner;
        }

        public List<ZLinkQueuedWireRecord> records() {
            return records;
        }

        public CompletionStage<Cut> cut() {
            return underGate(List.of(this), owner::cut);
        }

        public CompletionStage<Cut> capture() {
            return captureAll(List.of(this)).thenApply(cuts -> cuts.getFirst());
        }

        public CompletionStage<Boolean> tryFinishCapture(Cut cut) {
            return finishCapture(List.of(this), List.of(cut));
        }

        public CompletionStage<Boolean> tryEstablishDurableCut(Cut cut) {
            return establishDurableCut(List.of(this), List.of(cut));
        }

        public CompletionStage<Boolean> tryEstablishAndFinishCapture(Cut cut) {
            return establishAndFinishCapture(List.of(this), List.of(cut));
        }

        /**
         * Restores the retained entries when the relocation fails before the one-way cutover has
         * been accepted.
         */
        public CompletionStage<Boolean> abort() {
            return abortRetained(List.of(this));
        }

        public CompletionStage<Void> complete() {
            return completeAll(List.of(this));
        }

        private void completeDirect() {
            owner.complete();
        }
    }

    /**
     * Finishes several retained lanes at one owner-side linearization point. Every epoch is checked
     * while all lane monitors are held, so no lane can detach while another lane accepts an
     * unrecorded suffix.
     */
    public static CompletionStage<Boolean> finishCapture(List<Commit> commits, List<Cut> cuts) {
        List<Commit> owners = List.copyOf(commits);
        List<Cut> snapshots = List.copyOf(cuts);
        if (owners.isEmpty() || owners.size() != snapshots.size()) {
            throw new IllegalArgumentException(
                    "retained lane commits and cuts must have the same size");
        }
        return underGate(owners, () -> withLocks(owners, snapshots, 0, false));
    }

    public static CompletionStage<Boolean> establishDurableCut(
            List<Commit> commits, List<Cut> cuts) {
        List<Commit> owners = List.copyOf(commits);
        List<Cut> snapshots = List.copyOf(cuts);
        if (owners.isEmpty() || owners.size() != snapshots.size()) {
            throw new IllegalArgumentException(
                    "retained lane commits and cuts must have the same size");
        }
        return underGate(owners, () -> withLocks(owners, snapshots, 0, true));
    }

    /** Establishes and detaches one cut under the same lane-lock set. */
    public static CompletionStage<Boolean> establishAndFinishCapture(
            List<Commit> commits, List<Cut> cuts) {
        List<Commit> owners = List.copyOf(commits);
        List<Cut> snapshots = List.copyOf(cuts);
        if (owners.isEmpty() || owners.size() != snapshots.size()) {
            throw new IllegalArgumentException(
                    "retained lane commits and cuts must have the same size");
        }
        return underGate(owners, () -> withLocks(owners, snapshots, 0, true, true));
    }

    public static CompletionStage<Boolean> abortRetained(List<Commit> commits) {
        List<Commit> owners = List.copyOf(commits);
        if (owners.isEmpty()) return CompletableFuture.completedFuture(false);
        return underGate(owners, () -> withAbortLocks(owners, 0));
    }

    private static <T> CompletionStage<T> underGate(
            List<Commit> commits, java.util.function.Supplier<T> work) {
        ZLinkSerialExecutionQueue.SharedSpotGate gate =
                commits.stream()
                        .map(commit -> commit.owner.gate())
                        .filter(Objects::nonNull)
                        .findFirst()
                        .orElse(null);
        if (gate != null) return gate.controlAsync(work);
        try {
            return CompletableFuture.completedFuture(work.get());
        } catch (RuntimeException | Error failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    public static CompletionStage<List<Cut>> cutAll(List<Commit> commits) {
        List<Commit> owners = List.copyOf(commits);
        return underGate(owners, () -> owners.stream().map(commit -> commit.owner.cut()).toList());
    }

    public static CompletionStage<Void> completeAll(List<Commit> commits) {
        List<Commit> owners = List.copyOf(commits);
        return underGate(
                owners,
                () -> {
                    owners.forEach(Commit::completeDirect);
                    return null;
                });
    }

    public static CompletionStage<List<Cut>> captureAll(List<Commit> commits) {
        List<Commit> owners = List.copyOf(commits);
        if (owners.isEmpty())
            throw new IllegalArgumentException("at least one retained lane is required");
        return underGate(owners, () -> captureWithLocks(owners, 0));
    }

    private static List<Cut> captureWithLocks(List<Commit> commits, int index) {
        if (index < commits.size()) {
            synchronized (commits.get(index).owner.monitor()) {
                return captureWithLocks(commits, index + 1);
            }
        }
        List<Cut> cuts = commits.stream().map(commit -> commit.owner.cut()).toList();
        if (!withLocks(commits, cuts, 0, true, true))
            throw new IllegalStateException("retained capture lost its lane cut");
        return cuts;
    }

    private static boolean withAbortLocks(List<Commit> commits, int index) {
        if (index == commits.size()) {
            if (commits.stream().anyMatch(commit -> !commit.owner.canAbort())) {
                return false;
            }
            commits.forEach(commit -> commit.owner.abort());
            return true;
        }
        synchronized (commits.get(index).owner.monitor()) {
            return withAbortLocks(commits, index + 1);
        }
    }

    private static boolean withLocks(
            List<Commit> commits, List<Cut> cuts, int index, boolean establish) {
        return withLocks(commits, cuts, index, establish, false);
    }

    private static boolean withLocks(
            List<Commit> commits,
            List<Cut> cuts,
            int index,
            boolean establish,
            boolean finishAfterEstablish) {
        if (index == commits.size()) {
            for (int current = 0; current < commits.size(); current++) {
                if (!commits.get(current).owner.matches(cuts.get(current))) {
                    return false;
                }
            }
            for (int current = 0; current < commits.size(); current++) {
                if (establish) {
                    commits.get(current).owner.establish(cuts.get(current));
                }
                if (!establish || finishAfterEstablish) {
                    commits.get(current).owner.finish(cuts.get(current));
                }
            }
            return true;
        }
        synchronized (commits.get(index).owner.monitor()) {
            return withLocks(commits, cuts, index + 1, establish, finishAfterEstablish);
        }
    }

    private static final class Capture {
        private List<ZLinkQueuedWireRecord> records;
        private Owner owner;
    }
}
