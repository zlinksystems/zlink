package systems.zlink.framework.runtime.internal.drain;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicLong;

/** Coordinates application admission and its drain barrier per RouteMesh without locks. */
public final class ZLinkMeshDrainCoordinator {
    private static final long SEALED_BIT = Long.MIN_VALUE;
    private static final long COUNT_MASK = Long.MAX_VALUE;

    private final Map<String, MeshState> meshes = new LinkedHashMap<>();

    public ZLinkMeshDrainCoordinator(Collection<String> meshNames) {
        Objects.requireNonNull(meshNames, "meshNames");
        for (String meshName : meshNames) {
            meshes.put(Objects.requireNonNull(meshName, "meshName"), new MeshState());
        }
    }

    /** Acquires one unsealed claim without allocating a {@link Claim} wrapper. */
    public boolean tryAcquire(String meshName) {
        return requireMesh(meshName).tryAcquire();
    }

    /** Releases one claim previously acquired via {@link #tryAcquire(String)}. */
    public void release(String meshName) {
        requireMesh(meshName).release();
    }

    public Claim tryClaim(String meshName) {
        MeshState state = requireMesh(meshName);
        return state.tryAcquire() ? new Claim(state) : null;
    }

    public CompletionStage<Void> sealAndAwaitZero(String meshName) {
        seal(meshName);
        return awaitZero(meshName);
    }

    public void seal(String meshName) {
        requireMesh(meshName).seal();
    }

    public CompletionStage<Void> awaitZero(String meshName) {
        return requireMesh(meshName).zero;
    }

    public void sealAll() {
        meshes.values().forEach(MeshState::seal);
    }

    public CompletionStage<Void> awaitAllZero() {
        CompletableFuture<?>[] barriers =
                meshes.values().stream()
                        .map(state -> state.zero)
                        .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(barriers);
    }

    public boolean isSealed(String meshName) {
        return requireMesh(meshName).isSealed();
    }

    private MeshState requireMesh(String meshName) {
        MeshState state = meshes.get(meshName);
        if (state == null) {
            throw new IllegalArgumentException("unknown RouteMesh: " + meshName);
        }
        return state;
    }

    private static final class MeshState {
        private final CompletableFuture<Void> zero = new CompletableFuture<>();
        private final AtomicLong state = new AtomicLong();

        boolean tryAcquire() {
            while (true) {
                long current = state.get();
                if ((current & SEALED_BIT) != 0L) {
                    return false;
                }
                if ((current & COUNT_MASK) == COUNT_MASK) {
                    throw new IllegalStateException("drain claim count overflow");
                }
                if (state.compareAndSet(current, current + 1L)) {
                    return true;
                }
            }
        }

        void release() {
            while (true) {
                long current = state.get();
                if ((current & COUNT_MASK) == 0L) {
                    throw new IllegalStateException("drain claim released more than acquired");
                }
                long next = current - 1L;
                if (state.compareAndSet(current, next)) {
                    if (next == SEALED_BIT) {
                        zero.complete(null);
                    }
                    return;
                }
            }
        }

        void seal() {
            long updated = state.updateAndGet(current -> current | SEALED_BIT);
            if (updated == SEALED_BIT) {
                zero.complete(null);
            }
        }

        boolean isSealed() {
            return (state.get() & SEALED_BIT) != 0L;
        }
    }

    public static final class Claim implements AutoCloseable {
        private static final VarHandle STATE;

        static {
            try {
                STATE =
                        MethodHandles.lookup()
                                .findVarHandle(Claim.class, "state", MeshState.class);
            } catch (ReflectiveOperationException failure) {
                throw new ExceptionInInitializerError(failure);
            }
        }

        private MeshState state;

        private Claim(MeshState state) {
            this.state = state;
        }

        @Override
        public void close() {
            MeshState current = (MeshState) STATE.getAndSet(this, null);
            if (current != null) {
                current.release();
            }
        }
    }
}
