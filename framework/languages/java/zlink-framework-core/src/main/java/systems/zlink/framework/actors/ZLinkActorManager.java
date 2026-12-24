package systems.zlink.framework.actors;

import systems.zlink.framework.spots.SpotRef;

import java.util.Optional;
import java.util.concurrent.CompletionStage;

public interface ZLinkActorManager {
    /**
     * Creates an actor with a globally unique actor id. The actor type string is used only by
     * creation APIs and must match a value registered with {@code addActorFactory}.
     */
    ZLinkActorCreateCall create(String actorId, String actorType);

    /**
     * Looks up an existing actor by its globally unique actor id. Actor type is not part of the
     * lookup key.
     */
    CompletionStage<Optional<ActorRef>> find(String actorId);

    /**
     * Looks up the Spot the actor currently belongs to. Returns an empty result when the actor is
     * unknown or is not a member of any Spot.
     */
    CompletionStage<Optional<SpotRef>> findSpot(String actorId);

    /**
     * Destroys the exact actor incarnation identified by {@code actor}.
     *
     * <p>A missing incarnation is idempotent and completes with {@code false}. A generation
     * mismatch is rejected with {@code INVALID_OPERATION}; the manager never retargets the request
     * to a newer actor with the same id. The actor must already have left its user Spot.
     *
     * <p>The returned stage completes when the actor is recorded as being destroyed, wherever the
     * call is made: in a handler, timer or callback, outside any turn, or on another node. From
     * then on the actor takes no new work. The remaining cleanup (session binding, location and
     * registry entries) is not awaited, and its failure does not reach the caller; the owner node
     * records it in its diagnostics. A cleanup started by the actor's own handler turn, or by a
     * turn of the Entry Spot the actor is in, runs after that turn ends.
     *
     * <p>If the actor cannot be recorded as being destroyed, a call on the owner node fails with
     * that error and the actor keeps working. On another node such a call ends with the deadline
     * result.
     *
     * <p>Until the cleanup ends, {@code create} with the same id is rejected with {@code
     * ALREADY_EXISTS} and {@code getOrCreate} waits for the next incarnation. In the turn that
     * destroyed the actor, {@code getOrCreate} is rejected with {@code INVALID_OPERATION}.
     */
    CompletionStage<Boolean> destroy(ActorRef actor);

    /**
     * Finds an actor by id or creates it using the factory registered for the supplied actor type
     * string.
     */
    ZLinkActorGetOrCreateCall getOrCreate(String actorId, String actorType);
}
