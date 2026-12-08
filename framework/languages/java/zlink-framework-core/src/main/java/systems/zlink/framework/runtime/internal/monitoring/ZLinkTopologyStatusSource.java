package systems.zlink.framework.runtime.internal.monitoring;

import systems.zlink.framework.monitoring.ZLinkObservedStatus;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Flow;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

/** One source owns the published payload and sequence shared by queries and observers. */
public final class ZLinkTopologyStatusSource<T> {
    private final ConcurrentHashMap<String, Source> sources = new ConcurrentHashMap<>();
    private final BiFunction<String, T, T> snapshot;
    private final Function<T, Object> deliveryFingerprint;
    private final Predicate<T> terminal;
    private final Predicate<T> preserve;

    public ZLinkTopologyStatusSource(
            BiFunction<String, T, T> snapshot,
            Function<T, Object> fingerprint,
            BiFunction<T, Long, T> withSequence,
            ToLongFunction<T> sequence,
            Predicate<T> terminal,
            Predicate<T> preserve) {
        this(
                (key, previous) -> {
                    T current = snapshot.apply(key, previous);
                    if (previous == null) return withSequence.apply(current, 1L);
                    if (Objects.equals(fingerprint.apply(previous), fingerprint.apply(current))) {
                        return previous;
                    }
                    return withSequence.apply(
                            current, Math.addExact(sequence.applyAsLong(previous), 1));
                },
                terminal,
                preserve,
                fingerprint);
    }

    /** The projection returns the previous status unchanged or a fully sequenced successor. */
    public ZLinkTopologyStatusSource(
            BiFunction<String, T, T> snapshot,
            ToLongFunction<T> sequence,
            Predicate<T> terminal,
            Predicate<T> preserve) {
        this(snapshot, terminal, preserve, sequence::applyAsLong);
    }

    private ZLinkTopologyStatusSource(
            BiFunction<String, T, T> snapshot,
            Predicate<T> terminal,
            Predicate<T> preserve,
            Function<T, Object> deliveryFingerprint) {
        this.snapshot = snapshot;
        this.deliveryFingerprint = deliveryFingerprint;
        this.terminal = terminal;
        this.preserve = preserve;
    }

    public T snapshot(String sourceKey) {
        Source source = source(sourceKey);
        T published = source.status;
        source.publisher.signalIfSubscribed();
        return published;
    }

    public Flow.Publisher<ZLinkObservedStatus<T>> observe(String sourceKey, int capacity) {
        if (capacity < ZLinkStatusPublisher.MINIMUM_CAPACITY) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        Source source = source(sourceKey);
        return subscriber -> source.publisher.subscribe(subscriber, capacity);
    }

    public void onActiveSubscriptions(String sourceKey, Consumer<Boolean> listener) {
        source(sourceKey).publisher.onActiveSubscriptions(listener);
    }

    public void fail(String sourceKey, Throwable cause) {
        Source source = sources.get(sourceKey);
        if (source != null) source.publisher.fail(cause);
    }

    /** Signals the existing dispatcher; it never queries a runtime lane on the signaling thread. */
    public void signalAll() {
        sources.values().forEach(source -> source.publisher.signal());
    }

    public boolean isTerminal(String sourceKey) {
        Source source = sources.get(sourceKey);
        if (source == null) {
            return false;
        }
        T published = source.status;
        return terminal.test(published);
    }

    public void signal(String sourceKey) {
        Source source = sources.get(sourceKey);
        if (source != null) {
            source.publisher.signal();
        }
    }

    private Source source(String sourceKey) {
        Source current = sources.get(sourceKey);
        if (current == null) {
            // Projection can enter a runtime lane whose owner also reads this source.
            // Collect it before acquiring the source map's publication turn.
            Source created = new Source(sourceKey);
            current = sources.putIfAbsent(sourceKey, created);
            if (current == null) return created;
        }
        // A projection is published only from the status it was taken from. When another
        // publication won the turn first, either projection may describe the later runtime
        // state, so this caller takes its projection again from the status that won.
        boolean[] published = {false};
        while (!published[0]) {
            T previous = current.status;
            T projected = current.projectSnapshot(previous);
            sources.computeIfPresent(
                    sourceKey,
                    (key, source) -> {
                        if (source.status == previous) {
                            source.status = projected;
                            published[0] = true;
                        }
                        return source;
                    });
        }
        return current;
    }

    private final class Source {
        private final String key;
        private volatile T status;
        private final ZLinkStatusPublisher<T> publisher;

        private Source(String key) {
            this.key = key;
            status = snapshot.apply(key, null);
            publisher =
                    ZLinkStatusPublisher.create(
                            () -> source(key).status,
                            deliveryFingerprint,
                            ignored -> key,
                            ZLinkStatusPublisher.MINIMUM_CAPACITY,
                            terminal,
                            preserve);
        }

        private T projectSnapshot(T previous) {
            return terminal.test(previous) ? previous : snapshot.apply(key, previous);
        }
    }
}
