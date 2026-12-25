package systems.zlink.framework.runtime.binding;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;

/**
 * Lets the messages of one destination continue in arrival order although the reads they wait for
 * end in any order. Destinations do not wait for each other.
 *
 * <p>A message takes a place only when it has to wait or something waits ahead of it. A place opens
 * when nothing is ahead of it. A place that is retired disappears from the middle of the line, and
 * the places behind it still wait for the ones ahead of it.
 */
final class ZLinkIngressOrder<T> {
    // The monitor guards the links and every write. An arrival also reads the map without it.
    private final Map<String, Place<T>> last = new ConcurrentHashMap<>();
    private Throwable closed;

    /**
     * Takes a place behind the earlier messages of the destination. The arrivals of one origin come
     * one after another; those of different origins may overlap. Returns null when the message may
     * continue at once.
     */
    Place<T> arrive(String destination, boolean retirable, CompletableFuture<T> read) {
        if (!retirable && read.isDone() && !last.containsKey(destination)) return null;
        var place = new Place<T>(destination, retirable);
        place.open.whenComplete((opened, ignored) -> read.whenComplete(place::accept));
        boolean first;
        Throwable rejection;
        synchronized (this) {
            rejection = closed;
            first = rejection == null && link(place);
        }
        if (rejection != null) place.fail(rejection);
        else if (first) place.open.complete(null);
        return place;
    }

    /**
     * Dispatches the message and gives its place up when the dispatched task has ended or was
     * refused, whatever became of the message.
     */
    Executor leaving(Place<T> place, Executor dispatch) {
        if (place == null) return dispatch;
        return task -> {
            try {
                dispatch.execute(
                        () -> {
                            try {
                                task.run();
                            } finally {
                                leave(place);
                            }
                        });
            } catch (RuntimeException | Error refused) {
                leave(place);
                throw refused;
            }
        };
    }

    private void leave(Place<T> place) {
        Place<T> next;
        synchronized (this) {
            next = unlink(place);
        }
        place.complete(null);
        if (next != null) next.open.complete(null);
    }

    /** Fails the retirable messages of the destination. The others keep their order. */
    void retire(String destination, Throwable failure) {
        var retired = new ArrayList<Place<T>>();
        Place<T> next = null;
        synchronized (this) {
            var place = last.get(destination);
            while (place != null) {
                var ahead = place.ahead;
                if (place.retirable) {
                    next = unlink(place);
                    retired.add(place);
                }
                place = ahead;
            }
        }
        retired.forEach(place -> place.fail(failure));
        if (next != null) next.open.complete(null);
    }

    /** Fails every waiting message and every later one that would have to wait. */
    void close(Throwable failure) {
        var places = new ArrayList<Place<T>>();
        synchronized (this) {
            closed = failure;
            for (var tail : List.copyOf(last.values())) {
                for (var place = tail; place != null; ) {
                    var ahead = place.ahead;
                    unlink(place);
                    places.add(place);
                    place = ahead;
                }
            }
        }
        places.forEach(place -> place.fail(failure));
    }

    boolean isEmpty() {
        return last.isEmpty();
    }

    List<Place<T>> tails() {
        return List.copyOf(last.values());
    }

    private boolean link(Place<T> place) {
        place.linked = true;
        place.ahead = last.put(place.destination, place);
        if (place.ahead == null) return true;
        place.ahead.behind = place;
        return false;
    }

    /** Returns the place that opens because this one was the first. */
    private Place<T> unlink(Place<T> place) {
        if (!place.linked) return null;
        var ahead = place.ahead;
        var behind = place.behind;
        place.linked = false;
        place.ahead = null;
        place.behind = null;
        if (ahead != null) ahead.behind = behind;
        if (behind != null) behind.ahead = ahead;
        else if (ahead != null) last.put(place.destination, ahead);
        else last.remove(place.destination);
        return ahead == null ? behind : null;
    }

    /** Completes when its message has left the line, exceptionally when it was made to. */
    static final class Place<T> extends CompletableFuture<Void> {
        private final String destination;
        private final boolean retirable;
        private final CompletableFuture<Void> open = new CompletableFuture<>();
        private final CompletableFuture<T> accepted = new CompletableFuture<>();
        private boolean linked;
        private Place<T> ahead;
        private Place<T> behind;

        private Place(String destination, boolean retirable) {
            this.destination = destination;
            this.retirable = retirable;
        }

        /** What the message read, once it is its turn to continue. */
        CompletableFuture<T> accepted() {
            return accepted;
        }

        private void accept(T value, Throwable failure) {
            if (failure == null) accepted.complete(value);
            else accepted.completeExceptionally(failure);
        }

        private void fail(Throwable failure) {
            completeExceptionally(failure);
            accepted.completeExceptionally(failure);
        }
    }
}
