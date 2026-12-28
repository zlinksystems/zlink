package systems.zlink.framework.runtime.internal.service;

import systems.zlink.contracts.core.RoutingId;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** One submission order per physical Session binding. Acknowledgements do not own a place. */
public final class ZLinkBindingSubmissions {
    public record Binding(RoutingId owner, RoutingId session, long generation) {}

    private final Map<Binding, Place> tails = new HashMap<>();
    private final Map<Binding, LinkedHashSet<Relay>> awaitingReceipt = new HashMap<>();

    /** Slots are kept only for the lifetime of the journal owner's delivery stage. */
    public Relay reserveRelay(Binding binding) {
        synchronized (tails) {
            var relay = new Relay(binding, reserve(binding));
            awaitingReceipt.computeIfAbsent(binding, ignored -> new LinkedHashSet<>()).add(relay);
            return relay;
        }
    }

    public final class Relay {
        private final Binding binding;
        private volatile Place current;
        private Consumer<Throwable> replay;

        private Relay(Binding binding, Place current) {
            this.binding = binding;
            this.current = current;
        }

        private <T> CompletionStage<T> deliver(
                BiFunction<CompletableFuture<Void>, BooleanSupplier, CompletionStage<T>> send) {
            var received = new CompletableFuture<T>();
            Place place;
            synchronized (tails) {
                place = current;
                replay =
                        failure -> {
                            if (failure == null) sendCurrent(send, received);
                            else received.completeExceptionally(failure);
                        };
            }
            // The journal already checked the source lease again for a delivery after ACK timeout.
            if (place.released()) sendAttempt(place, send, received, null);
            else sendCurrent(send, received);
            return received;
        }

        private <T> void sendCurrent(
                BiFunction<CompletableFuture<Void>, BooleanSupplier, CompletionStage<T>> send,
                CompletableFuture<T> received) {
            Place place;
            synchronized (tails) {
                if (replay == null || received.isDone()) return;
                place = current;
            }
            place.submit(
                            () -> {
                                var accepted = new CompletableFuture<Void>();
                                sendAttempt(place, send, received, accepted);
                                return accepted;
                            })
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null && current == place) {
                                    received.completeExceptionally(failure);
                                }
                            });
        }

        private <T> void sendAttempt(
                Place place,
                BiFunction<CompletableFuture<Void>, BooleanSupplier, CompletionStage<T>> send,
                CompletableFuture<T> received,
                CompletableFuture<Void> accepted) {
            send.apply(accepted, () -> current == place)
                    .whenComplete(
                            (value, failure) -> {
                                if (current != place) return;
                                if (failure == null) received.complete(value);
                                else received.completeExceptionally(failure);
                            });
        }

        public void discard() {
            synchronized (tails) {
                replay = null;
                var active = awaitingReceipt.get(binding);
                if (active != null && active.remove(this) && active.isEmpty()) {
                    awaitingReceipt.remove(binding);
                }
            }
            current.discard();
        }
    }

    public CompletionStage<Void> submit(Binding binding, Supplier<CompletionStage<Void>> action) {
        return reserve(binding).submit(action);
    }

    public CompletionStage<Void> submit(
            Binding binding, Function<BooleanSupplier, CompletionStage<Void>> action) {
        return reserve(binding).submit(action);
    }

    public Place reserve(Binding binding) {
        Place place;
        synchronized (tails) {
            place = new Place(tails.get(binding));
            tails.put(binding, place);
        }
        place.submitted.whenComplete(
                (ignored, failure) -> {
                    synchronized (tails) {
                        tails.remove(binding, place);
                    }
                });
        return place;
    }

    public void reconnect(RoutingId owner) {
        var actions = new ArrayList<Consumer<Throwable>>();
        synchronized (tails) {
            awaitingReceipt.forEach(
                    (key, active) -> {
                        if (owner.equals(key.owner())) {
                            for (var relay : active) {
                                if (relay.replay != null) actions.add(relay.replay);
                            }
                        }
                    });
        }
        actions.forEach(action -> action.accept(null));
    }

    /** Retire the detached chain from newest to oldest so no successor can reach a new route. */
    public void disconnect(RoutingId owner, Throwable failure) {
        var retiring = new ArrayList<Place>();
        var closing = new ArrayList<Consumer<Throwable>>();
        synchronized (tails) {
            tails.entrySet()
                    .removeIf(
                            entry -> {
                                if (owner != null && !entry.getKey().owner().equals(owner)) {
                                    return false;
                                }
                                retiring.add(entry.getValue());
                                return true;
                            });
            if (owner == null) {
                for (var rows : awaitingReceipt.values()) {
                    for (var row : rows) {
                        if (row.replay != null) closing.add(row.replay);
                    }
                }
                awaitingReceipt.clear();
            } else {
                // A live journal owner replays its unacknowledged rows on the new route.
                // Reinstall the original order before admitting new turns on that route.
                awaitingReceipt.forEach(
                        (key, active) -> {
                            if (owner.equals(key.owner())) {
                                for (var relay : active) relay.current = reserve(key);
                            }
                        });
            }
        }
        for (var tail : retiring) {
            for (var place = tail; place != null; ) {
                var previous = place.previous;
                place.submitted.completeExceptionally(failure);
                place = previous;
            }
        }
        closing.forEach(action -> action.accept(failure));
    }

    /** The first successful submission releases the binding independently of command 46. */
    public static <T> CompletionStage<T> submitRelay(
            Relay reservation, Function<CompletableFuture<Void>, CompletionStage<T>> send) {
        return submitRelay(reservation, (submitted, ignored) -> send.apply(submitted));
    }

    public static <T> CompletionStage<T> submitRelay(
            Relay reservation,
            BiFunction<CompletableFuture<Void>, BooleanSupplier, CompletionStage<T>> send) {
        if (reservation == null) return send.apply(null, () -> true);
        return reservation.deliver(send);
    }

    public static final class Place {
        private volatile Place previous;
        private boolean claimed;
        private final CompletableFuture<Void> submitted = new CompletableFuture<>();

        private Place(Place previous) {
            this.previous = previous;
        }

        public CompletionStage<Void> submit(Supplier<CompletionStage<Void>> action) {
            return submit(ignored -> action.get());
        }

        public CompletionStage<Void> submit(
                Function<BooleanSupplier, CompletionStage<Void>> action) {
            synchronized (this) {
                if (claimed) return submitted.minimalCompletionStage();
                claimed = true;
            }
            var prior = previous;
            var ready =
                    prior == null
                            ? CompletableFuture.<Void>completedFuture(null)
                            : prior.submitted.handle((ignored, failure) -> (Void) null);
            ready.thenCompose(
                            ignored -> {
                                previous = null;
                                if (submitted.isDone()) return submitted;
                                return action.apply(() -> !submitted.isDone());
                            })
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) submitted.complete(null);
                                else submitted.completeExceptionally(failure);
                            });
            return submitted.minimalCompletionStage();
        }

        public boolean released() {
            return submitted.isDone();
        }

        public void discard() {
            if (!released()) submit(() -> CompletableFuture.completedFuture(null));
        }
    }
}
