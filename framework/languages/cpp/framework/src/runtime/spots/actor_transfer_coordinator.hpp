/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/execution/state_lane.hpp"
#include <cassert>
#include <limits>

#include <zlink/framework/contracts/actors/actor.hpp>
#include <zlink/framework/contracts/errors/result.hpp>

#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/actor_handoff_identity.hpp"
#include "runtime/spots/message_follow_suppression_registry.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace zlink::framework::runtime
{
struct serial_application_record_t;
}

namespace zlink::framework::detail
{

class lane_completion_waiter_t;

inline constexpr std::size_t max_pending_handoff_requests = 1024;

enum class actor_move_phase_t
{
    source_reserved,
    local,
    local_completion_failed,
    source_remote,
    target_committing,
    target_committed, // Target authority is committed; Join completion still owns the barrier.
    reconcile,
    remote_join_completion_sealed // Commit has ended. The Actor route owns the seal's lifetime.
};

struct pending_actor_admission_t
{
    std::string actor_key;
    actor_ref_t source_actor;
    spot_id_t source_spot_id;
    spot_id_t target_spot_id;
    // Only command-28's canonical non-entry branch creates this admission.
    // Legacy/maintenance transfers may use the same coordinator, but do not
    // carry the durable routed-Join recovery contract.
    bool canonical_application_join = false;
    std::chrono::steady_clock::time_point deadline;
    std::uint64_t completion_operation_id_high = 0;
    std::uint64_t completion_operation_id_low = 0;
    std::string reservation_token;
    std::uint64_t reserved_payload_bytes = 0;
    std::uint64_t target_spot_generation = 0;
    std::uint64_t target_spot_authority_owner_generation = 0;
    std::uint64_t source_actor_authority_owner_generation = 0;
    std::uint64_t source_node_generation = 0;
    std::uint64_t source_owner_lease_generation = 0;
    std::optional<message_t> admission_reply;
    std::vector<std::uint8_t> session_relocation_route;
    std::string session_relocation_actor_type;
    std::uint64_t session_relocation_target_owner_lease_generation = 0;
    std::uint64_t session_relocation_committed_previous_authority_owner_generation = 0;
    std::uint64_t session_relocation_committed_target_authority_owner_generation = 0;

    bool matches_prepare (const actor_ref_t &actor,
                          const spot_id_t &source_spot,
                          const spot_id_t &target_spot,
                          std::uint64_t operation_high,
                          std::uint64_t operation_low) const;
};

struct handoff_packet_t;

struct discarded_actor_admission_t
{
    std::string transfer_id;
    pending_actor_admission_t admission;
    std::vector<handoff_packet_t> discarded_backlog;
};

struct actor_transfer_cleanup_snapshot_t
{
    std::vector<discarded_actor_admission_t> expired_admissions;
    std::vector<std::string> blocked_dispatch_keys;
};

struct removed_actor_message_follow_t
{
    std::string actor_key;
    runtime::protocol::actor_route_fence_t source_fence;
    std::string transfer_id;
    spot_route_t target_route;
    std::uint64_t target_generation = 0;
};

struct actor_message_follow_target_t
{
    actor_ref_t actor;
    spot_route_t route;
    runtime::protocol::actor_route_fence_t source_fence;
    runtime::protocol::actor_route_fence_t target_fence;
};

// Captured at mark_reconcile time (the FINALIZE call site already holds all
// of this -- no Location Store re-derivation needed later) so a reconcile
// deadline can reconcile against the Location Store's authority instead of
// blindly replaying locally. See take_due_reconciles.
struct reconcile_target_context_t
{
    spot_route_t target_route;
    actor_ref_t target_actor;
    runtime::protocol::actor_route_fence_t source_fence;
    runtime::protocol::actor_route_fence_t target_fence;
    std::string transfer_id;
};

struct expired_reconcile_t
{
    std::string actor_key;
    std::optional<reconcile_target_context_t> context;
};

// One in-flight actor packet preserved while its actor is moving (spot-actor
// spec §10). Sends are preserved and replayed transparently; a request is also
// preserved (§10.2-1) so it still reaches the committed target's handler even
// after the caller's reply channel has re-resolved or timed out (§10.5 late
// reply) — the replayed request's reply is best-effort.
struct handoff_packet_t
{
    std::string packet_name;
    std::vector<std::uint8_t> payload;
    std::string content_type;
    std::map<std::string, std::string> metadata;
    bool is_request = false;
    std::shared_ptr<runtime::serial_application_record_t> application_record;
    handoff_identity_t identity;
};

/* These framework-owned metadata keys preserve the routing context needed by
 * a late handoff relay. They never enter application metadata because the
 * public context projection filters the __zlink namespace. */
inline constexpr char actor_request_id_key[] = "__zlink.actorRequestId";

inline constexpr std::string_view actor_handoff_route_actor_id_key =
  "__zlink.actorHandoffRouteActorId";
inline constexpr std::string_view actor_handoff_route_object_generation_key =
  "__zlink.actorHandoffRouteObjectGeneration";
inline constexpr std::string_view actor_handoff_route_target_node_key =
  "__zlink.actorHandoffRouteTargetNode";
inline constexpr std::string_view actor_handoff_route_target_node_generation_key =
  "__zlink.actorHandoffRouteTargetNodeGeneration";
inline constexpr std::string_view actor_handoff_route_authority_generation_key =
  "__zlink.actorHandoffRouteAuthorityGeneration";
inline constexpr std::string_view actor_handoff_route_lease_generation_key =
  "__zlink.actorHandoffRouteLeaseGeneration";
inline constexpr std::string_view actor_handoff_hop_count_key = "__zlink.actorHandoffHopCount";
inline constexpr std::string_view actor_handoff_deadline_key = "__zlink.actorHandoffDeadline";

struct actor_move_completion_t
{
    std::optional<std::chrono::steady_clock::duration> elapsed;
    std::vector<handoff_packet_t> backlog;
    bool completed = false;
};


enum class handoff_append_result_t
{
    appended,
    not_moving,
    duplicate_request,
    join_completion_failed
};

struct actor_transfer_dispatch_state_snapshot_t
{
    bool matches_message_follow_source = false;
    bool transfer_in_progress = false;
};

struct actor_transfer_packet_admission_t
{
    bool matches_message_follow_source = false;
    std::optional<bool> queue_submission;
    std::optional<runtime::protocol::actor_route_fence_t> message_follow_source;
    handoff_append_result_t append_result = handoff_append_result_t::not_moving;
    // Returned only when neither backlog nor a prepared queue took the packet.
    std::optional<handoff_packet_t> released_packet;
};

class actor_transfer_coordinator_t
{
  public:
    using backlog_result_t = std::shared_ptr<std::vector<handoff_packet_t>>;
    using begin_commit_result_t =
      std::pair<std::optional<pending_actor_admission_t>, backlog_result_t>;

    // Task values carry the owner turn's decision. The backlog holder carries
    // packet storage without copying packets when a task copies its result.
    task_t<bool> message_follow_targets_node_async (
      std::string actor_key,
      zlink::routing_id_t node,
      runtime::protocol::actor_route_fence_t source_fence = {}) const;
    struct remote_source_transfer_t
    {
        std::string transfer_id;
        std::uint64_t previous_owner_generation;
    };
    task_t<std::optional<remote_source_transfer_t>>
    remote_source_transfer_async (std::string actor_key) const;
    task_t<bool> matches_remote_source_transfer_async (std::string actor_key,
                                                       std::string transfer_id) const;
    task_t<std::optional<pending_actor_admission_t>>
    admission_async (std::string transfer_id) const;
    task_t<result_t<void>>
    take_join_preparation_async (std::string transfer_id,
                                 std::string reservation_token,
                                 std::chrono::steady_clock::time_point received_at,
                                 std::chrono::steady_clock::time_point deadline);
    task_t<bool> begin_commit_async (std::string transfer_id,
                                     actor_ref_t source_actor,
                                     spot_id_t target_spot_id,
                                     std::chrono::steady_clock::time_point deadline,
                                     std::stop_token cancellation);
    task_t<backlog_result_t> fail_commit_async (std::string transfer_id, bool reconcile);

    task_t<bool> try_seal_maintenance_inventory (std::chrono::steady_clock::time_point deadline_at =
                                                   std::chrono::steady_clock::time_point::max ());
    task_t<void> end_maintenance_inventory ();
    // The reservation may carry the transfer ID that the deferred join will
    // use, so packets preserved before transfer-out already emit their
    // handoff markers under the final transfer correlation.
    task_t<void> wait_for_source_completion (
      std::string actor_key,
      std::function<task_t<std::shared_ptr<lane_completion_waiter_t>> ()> retired_source = {});
    std::shared_ptr<lane_completion_waiter_t>
    source_cleanup_completion (const std::string &actor_key, const std::string &transfer_id);
    task_t<void> wait_for_source_completions (std::chrono::steady_clock::time_point deadline_at =
                                                std::chrono::steady_clock::time_point::max ());
    result_t<void> try_reserve_source (
      const std::string &actor_key,
      std::string transfer_id = {},
      bool pending_relocation_request = false,
      std::function<std::optional<framework_error_kind_t> ()> relocation_rejection = {});
    result_t<void> try_begin_local (const std::string &actor_key);
    task_t<void> mark_initial_entry_committed (const std::string &actor_key,
                                               std::uint64_t generation);
    task_t<bool> blocks_destroy_async (std::string actor_key, std::uint64_t generation);
    // A committed target returns the backlog it retired, including an empty
    // backlog when no packet was retained. A local Join keeps its sealed prefix.
    task_t<backlog_result_t> seal_failed_join_completion (std::string actor_key,
                                                          std::string committed_handoff_id = {});
    backlog_result_t seal_committed_target (const std::string &actor_key);
    task_t<void> retire_remote_join_seal_async (std::string actor_key);
    result_t<void> try_begin_source_remote (const std::string &actor_key,
                                            std::string transfer_id = {},
                                            std::uint64_t previous_owner_generation = 0);
    std::vector<handoff_packet_t>
    cancel_move (const std::string &actor_key,
                 std::string expected_source_transfer = {},
                 const lane_completion_waiter_t *source_cleanup = nullptr);
    void seal_source_admission ();
    void mark_reconcile (const std::string &actor_key,
                         std::chrono::steady_clock::duration bound,
                         std::optional<reconcile_target_context_t> context = std::nullopt);
    // Takes due reconcile moves with the captured target identity and advances
    // their existing deadline to the next management attempt.
    // The caller reconciles against the Location Store's authority (spec 28
    // relay-ready irreversibility: never blind-replay locally once FINALIZE
    // may have reached the target) -- see move_state_t's next_reconcile_at
    // comment.
    std::vector<expired_reconcile_t>
    take_due_reconciles (std::chrono::steady_clock::time_point now);
    // Returns the out→commit-ack elapsed time when the completed move was a
    // source-remote transfer (runtime-metrics §4.3 duration window); local
    // moves complete with nullopt.
    std::optional<std::chrono::steady_clock::duration> complete_move (const std::string &actor_key);
    // Queue restoration accepts the full prefix on this lane before ending
    // the move. Without a prefix receiver, Message Follow takes one batch
    // and ends the move at the next atomic empty-backlog observation.
    // A deferred source completion may only finish its original reservation.
    actor_move_completion_t
    finish_move_replay (const std::string &actor_key,
                        std::function<void (std::vector<handoff_packet_t>)> accept_prefix = {},
                        std::string expected_source_transfer = {},
                        const lane_completion_waiter_t *source_cleanup = nullptr);
    // Lifecycle operations are blocked by a move in progress. A committed
    // target seal rejects application packets until its Actor route retires.
    bool blocks_dispatch (const std::string &actor_key) const;
    task_t<bool> blocks_dispatch_async (std::string actor_key) const;
    std::optional<actor_move_phase_t> phase (const std::string &actor_key) const;
    std::optional<std::string> transfer_id (const std::string &actor_key) const;
    std::optional<std::string> reserved_source_transfer_id (const std::string &actor_key) const;
    bool reserved_with_pending_relocation_request (const std::string &actor_key) const;
    bool matches_remote_source_transfer (const std::string &actor_key,
                                         const std::string &transfer_id) const;

    // In-flight handoff (spot-actor spec §10). Packets are preserved in arrival
    // order until the commit path drains them into the commit request.
    handoff_append_result_t try_append_backlog (const std::string &actor_key,
                                                handoff_packet_t packet);
    // Projects the fresh Message Follow/transfer state and makes the backlog
    // admission decision in the same coordinator turn. A packet already on a
    // committed source edge bypasses the local moving backlog.
    actor_transfer_packet_admission_t admit_dispatch_packet (
      const std::string &actor_key,
      const runtime::protocol::actor_route_fence_t *source_fence,
      bool targets_current_authority,
      handoff_packet_t packet,
      std::function<bool ()> submit = {},
      const runtime::protocol::actor_route_fence_t *prepared_authority = nullptr,
      std::uint64_t prepared_generation = 0);
    // Stages one retained source batch ahead of target arrivals. Only the
    // exact committing transfer can stage the batch.
    bool stage_commit_backlog (const std::string &transfer_id,
                               std::vector<handoff_packet_t> backlog);
    void prepend_source_suffix (const std::string &actor_key, std::vector<handoff_packet_t> suffix);
    std::vector<handoff_packet_t> take_backlog (const std::string &actor_key);

    // Message Follow route lifetime (§10.4): each committed source fence keeps
    // its own bounded route until the configured duration expires. Rapid
    // repeated relocations can retain more than one source fence for one Actor.
    void activate_message_follow (const std::string &actor_key,
                                  runtime::protocol::actor_route_fence_t source_fence,
                                  actor_ref_t target_actor,
                                  spot_route_t target_route,
                                  runtime::protocol::actor_route_fence_t target_fence,
                                  std::chrono::steady_clock::time_point remove_at,
                                  std::string transfer_id = {});
    bool matches_message_follow_source (
      const std::string &actor_key,
      const runtime::protocol::actor_route_fence_t &source_fence) const;
    // Both values decide one dispatch admission phase. Project them in one
    // coordinator turn; callers take a fresh snapshot for a later phase.
    actor_transfer_dispatch_state_snapshot_t
    project_dispatch_state (const std::string &actor_key,
                            const runtime::protocol::actor_route_fence_t *source_fence) const;
    std::optional<actor_message_follow_target_t>
    message_follow_target (const std::string &actor_key,
                           const runtime::protocol::actor_route_fence_t &source_fence) const;
    bool has_message_follow_route (const std::string &actor_key) const;
    // True when any active Message Follow route for actor_key points at the
    // given node. A pending handoff request recorded without a route fence
    // (the requester attached none) cannot name the exact followed edge, so
    // its terminal is admitted against the node identity of the retained
    // follow targets instead.
    bool message_follow_targets_node (const std::string &actor_key,
                                      const zlink::routing_id_t &node) const;
    // A cold hit (no incoming follow fence, e.g. a client probing the old
    // owner directly) has no fence to match against. It does carry the
    // ObjectGeneration it believes the Actor is still at, which relocation
    // preserves; find the retained route's own source fence for that
    // generation so the caller can drive the normal fence-validated relay
    // path with it.
    std::optional<runtime::protocol::actor_route_fence_t>
    message_follow_source_for_generation (const std::string &actor_key,
                                          std::uint64_t generation) const;
    result_t<std::optional<actor_message_follow_target_t>>
    try_acquire_message_follow (const std::string &actor_key,
                                std::uint64_t generation,
                                std::size_t payload_bytes,
                                std::size_t hop_count,
                                const runtime::protocol::actor_route_fence_t &source_fence);
    void release_message_follow (const std::string &actor_key,
                                 const runtime::protocol::actor_route_fence_t &source_fence,
                                 std::size_t payload_bytes);
    bool try_begin_message_follow_notification (
      const std::string &actor_key,
      const runtime::protocol::actor_route_fence_t &source_fence,
      const runtime::protocol::actor_route_fence_t &target_fence);
    bool complete_message_follow_notification (
      const std::string &actor_key,
      const runtime::protocol::actor_route_fence_t &source_fence,
      const runtime::protocol::actor_route_fence_t &target_fence,
      bool transport_accepted);
    std::vector<removed_actor_message_follow_t>
    remove_expired_message_follow (std::chrono::steady_clock::time_point now);
    std::optional<removed_actor_message_follow_t>
    remove_message_follow (const std::string &actor_key,
                           const runtime::protocol::actor_route_fence_t &source_fence,
                           const runtime::protocol::actor_route_fence_t &target_fence);

    using admission_rejection_t = std::function<std::optional<framework_error_kind_t> ()>;
    result_t<void> try_add_admission (std::string transfer_id,
                                      pending_actor_admission_t admission,
                                      std::string *displaced_transfer = nullptr,
                                      std::vector<handoff_packet_t> *discarded_backlog = nullptr,
                                      const std::atomic_bool *admission_seal = nullptr,
                                      admission_rejection_t relocation_rejection = {});
    task_t<result_t<void>>
    try_add_admission_async (std::string transfer_id,
                             pending_actor_admission_t admission,
                             std::string &displaced_transfer,
                             std::vector<handoff_packet_t> &discarded_backlog,
                             const std::atomic_bool *admission_seal = nullptr,
                             admission_rejection_t relocation_rejection = {});
    std::optional<pending_actor_admission_t> admission (const std::string &transfer_id) const;
    // True iff transfer_id is still the move actor_key is tracking. A
    // caller that unlocks around external side effects (e.g. the joined
    // callback in prepare_remote_actor_to_spot) re-checks this immediately
    // before publishing an effect a newer, evicting attempt must not race
    // (spec 15 §4.2 newest-attempt-wins).
    bool is_current (const std::string &actor_key, const std::string &transfer_id) const;
    std::optional<pending_actor_admission_t>
    begin_commit (const std::string &transfer_id,
                  const actor_ref_t &source_actor,
                  const spot_id_t &target_spot_id,
                  std::vector<handoff_packet_t> &discarded_backlog);
    std::optional<pending_actor_admission_t> pending_commit (const std::string &transfer_id,
                                                             const actor_ref_t &source_actor,
                                                             const spot_id_t &target_spot_id) const;
    std::optional<pending_actor_admission_t>
    completed_commit (const std::string &transfer_id,
                      const actor_ref_t &source_actor,
                      const spot_id_t &target_spot_id) const;
    // Atomically closes the exact target move, publishes its completed
    // admission, and transfers every retained packet to the active Actor turn.
    // A missing value means the transfer or generation fence no longer matches.
    std::optional<std::vector<handoff_packet_t>>
    complete_commit_and_take_backlog (const std::string &transfer_id,
                                      const actor_ref_t &source_actor,
                                      const spot_id_t &target_spot_id);
    bool mark_target_committed (const std::string &transfer_id,
                                const actor_ref_t &source_actor,
                                const spot_id_t &target_spot_id);
    bool stage_session_relocation_route (const std::string &transfer_id,
                                         std::vector<std::uint8_t> route,
                                         std::string actor_type,
                                         std::uint64_t target_owner_lease_generation);
    bool
    commit_session_relocation_route_authority (const std::string &transfer_id,
                                               std::uint64_t previous_authority_owner_generation,
                                               std::uint64_t target_authority_owner_generation);
    std::vector<handoff_packet_t> fail_commit (const std::string &transfer_id, bool reconcile);
    void complete_commit (const std::string &transfer_id);
    using pending_restore_t =
      std::function<bool (const std::string &, const pending_actor_admission_t &)>;
    task_t<actor_transfer_cleanup_snapshot_t>
    cleanup_expired_async (std::chrono::steady_clock::time_point now,
                           std::vector<std::string> blocked_candidates,
                           pending_restore_t has_pending_restore = {});
    task_t<std::vector<discarded_actor_admission_t>> discard_unclaimed_admissions_async ();
    task_t<bool> has_active_work_async () const;
    std::size_t pending_count () const;
    // True when an admission expiry, a reconcile, or a Message Follow route
    // removal may be due at now. The coordinator keeps an early bound of its
    // next due instant (spec 08 section 4.2); next_activity skips its lane
    // turn when no deadline exists.
    bool due (std::chrono::steady_clock::time_point now) const noexcept;
    std::optional<std::chrono::steady_clock::time_point> next_activity () const;
    void set_activity_handler (std::function<void ()> handler);

    std::string next_transfer_id (const std::string &node_rid);

  private:
    friend struct actor_transfer_coordinator_test_access_t;
    bool try_add_admission_on_lane (std::string transfer_id,
                                    pending_actor_admission_t admission,
                                    std::string *displaced_transfer,
                                    std::vector<handoff_packet_t> *discarded_backlog);
    pending_actor_admission_t *
    session_relocation_admission_on_lane (const std::string &transfer_id);
    std::optional<actor_message_follow_target_t> message_follow_target_on_lane (
      const std::string &actor_key,
      const runtime::protocol::actor_route_fence_t &source_fence) const;
    bool message_follow_targets_node_on_lane (
      const std::string &actor_key,
      const zlink::routing_id_t &node,
      const runtime::protocol::actor_route_fence_t &source_fence) const;
    bool matches_remote_source_transfer_on_lane (const std::string &actor_key,
                                                 const std::string &transfer_id) const;
    std::optional<pending_actor_admission_t>
    admission_on_lane (const std::string &transfer_id) const;
    std::optional<removed_actor_message_follow_t>
    remove_message_follow_on_lane (const std::string &actor_key,
                                   const runtime::protocol::actor_route_fence_t &source_fence,
                                   const runtime::protocol::actor_route_fence_t &target_fence);
    begin_commit_result_t begin_commit_on_lane (const std::string &transfer_id,
                                                const actor_ref_t &source_actor,
                                                const spot_id_t &target_spot_id,
                                                std::chrono::steady_clock::time_point deadline,
                                                std::stop_token cancellation);
    backlog_result_t complete_commit_and_take_backlog_on_lane (const std::string &transfer_id,
                                                               const actor_ref_t &source_actor,
                                                               const spot_id_t &target_spot_id);
    backlog_result_t seal_remote_join_on_lane (const std::string &actor_key,
                                               const std::string &handoff_id);
    backlog_result_t fail_commit_on_lane (const std::string &transfer_id, bool reconcile);

    struct move_state_t
    {
        actor_move_phase_t phase;
        std::string transfer_id;
        std::optional<std::chrono::steady_clock::time_point> transfer_started_at;
        std::shared_ptr<lane_completion_waiter_t> close_completion;
        // reconcile is entered for a genuinely ambiguous outcome (e.g. the
        // FINALIZE/cutover submission itself failed, so the source cannot
        // tell whether the target ever received it) where nothing today
        // reconciles against authority truth. Bound it so a stuck reconcile
        // cannot park requests in the backlog forever (spec 28: never
        // unbounded queueing). After that first bound, this same timestamp
        // schedules the next management reconciliation attempt.
        std::optional<std::chrono::steady_clock::time_point> next_reconcile_at;
        // Target identity captured at mark_reconcile time so the deadline
        // handler can adopt the target route (spec 28) without a second
        // Location Store resolver lookup for the target's spot address.
        std::optional<reconcile_target_context_t> reconcile_context;
        bool pending_relocation_request_at_reservation = false;
        std::chrono::steady_clock::time_point join_completion_sealed_at;
        std::uint64_t previous_owner_generation = 0;
        std::optional<std::uint64_t> initial_entry_generation;
    };

    static bool is_remote_source_transfer (const move_state_t &move) noexcept
    {
        return is_source_move (move) && move.phase != actor_move_phase_t::source_reserved;
    }
    static bool is_source_move (const move_state_t &move) noexcept;
    static std::shared_ptr<lane_completion_waiter_t> close_completion_on_lane (move_state_t &move);

    struct message_follow_route_t
    {
        runtime::protocol::actor_route_fence_t source_fence;
        actor_ref_t target_actor;
        spot_route_t target_route;
        runtime::protocol::actor_route_fence_t target_fence;
        std::chrono::steady_clock::time_point remove_at;
        std::string transfer_id;
        std::size_t in_flight_messages = 0;
        std::size_t in_flight_bytes = 0;
        message_follow_suppression_key_t suppression_key;
    };

    std::optional<runtime::protocol::actor_route_fence_t>
    message_follow_source_for_generation_unlocked (const std::string &actor_key,
                                                   std::uint64_t generation,
                                                   std::chrono::steady_clock::time_point now) const;
    bool matches_message_follow_source_unlocked (
      const std::string &actor_key,
      const runtime::protocol::actor_route_fence_t &source_fence,
      std::chrono::steady_clock::time_point now) const;
    actor_transfer_cleanup_snapshot_t
    cleanup_expired_on_lane (std::chrono::steady_clock::time_point now,
                             const std::vector<std::string> &blocked_candidates,
                             const pending_restore_t &has_pending_restore);
    std::vector<discarded_actor_admission_t>
    take_unclaimed_admissions_on_lane (std::optional<std::chrono::steady_clock::time_point> now,
                                       const pending_restore_t &has_pending_restore = {});
    actor_transfer_dispatch_state_snapshot_t
    project_dispatch_state_unlocked (const std::string &actor_key,
                                     const runtime::protocol::actor_route_fence_t *source_fence,
                                     std::chrono::steady_clock::time_point now) const;
    // Consumes packet only when the result is `appended`; otherwise the packet
    // is left intact for the caller to hand back.
    handoff_append_result_t try_append_backlog_unlocked (const std::string &actor_key,
                                                         handoff_packet_t &packet);

    void erase_move_on_lane (const std::string &actor_key,
                             const lane_completion_waiter_t *source_cleanup = nullptr);

    const move_state_t *blocking_move_on_lane (const std::string &actor_key) const;
    bool has_blocking_transfer_on_lane (const std::string &actor_key) const;
    bool has_message_follow_route_on_lane (const std::string &actor_key) const;
    bool matches_source_reservation_on_lane (const std::string &actor_key,
                                             const std::string &transfer_id) const;

    result_t<void> try_claim_source_on_lane (const std::string &actor_key, move_state_t move);
    // Existing source claims keep their native admission until terminal.
    bool _source_claims_sealed = false;
    bool _source_draining = false;

    mutable runtime::state_lane_t _lane;
    // Earliest due instant, written on the lane. A lane turn that adds a
    // deadline resets it to due_now; the next scan publishes the bound again.
    static constexpr std::chrono::steady_clock::rep due_now =
      std::numeric_limits<std::chrono::steady_clock::rep>::min ();
    static constexpr std::chrono::steady_clock::rep never_due =
      std::numeric_limits<std::chrono::steady_clock::rep>::max ();
    mutable std::atomic<std::chrono::steady_clock::rep> _next_due{due_now};
    void wake_management_on_lane () const noexcept
    {
        _next_due.store (due_now, std::memory_order_release);
    }
    std::chrono::steady_clock::rep next_due_on_lane () const;
    std::function<void ()> _activity_handler;
    std::map<std::string, move_state_t> _moves;
    struct admission_entry_t
    {
        pending_actor_admission_t admission;
        std::vector<handoff_packet_t> backlog;
        std::shared_ptr<lane_completion_waiter_t> close_completion;
    };
    static std::shared_ptr<lane_completion_waiter_t>
    close_admission_completion_on_lane (admission_entry_t &entry);
    static void complete_admission_on_lane (admission_entry_t &entry);
    std::map<std::string, admission_entry_t> _admissions;
    std::map<std::string, pending_actor_admission_t> _completed_admissions;
    std::map<std::string, std::vector<handoff_packet_t>> _backlogs;
    std::map<std::string, std::vector<message_follow_route_t>> _message_follow_routes;
    message_follow_suppression_registry_t _message_follow_suppression;
    std::uint64_t _next_transfer_id = 1;
};

} // namespace zlink::framework::detail
