/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/execution/state_lane.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/stateful/stateful_object_runtime.hpp"
#include "runtime/execution/serial_application_record.hpp"

#include <zlink/framework/contracts/locations/stores.hpp>

#include <cstddef>
#include <cstdint>
#include <array>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <limits>
#include <atomic>
#include <map>
#include <variant>
#include <tuple>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace zlink::framework::runtime::stateful
{

bool frozen_matches_relocation_participant (const service::v1::FrozenRecord &frozen,
                                            const protocol::relocation_object_t &participant);
void report_instance_spot_follow_drop (mesh::raw_mesh_node_owner_t &transport,
                                       const protocol::instance_spot_activation_header_t &header,
                                       const protocol::application_payload_t &payload);

struct accepted_record_authority_query_t
{
    object_ref_t target;
    std::vector<std::uint8_t> source_node_routing_id;
    std::uint64_t source_node_generation = 0;
    // The source original the publication owner read when the record was accepted.
    std::optional<mesh::request_source_t> source_original;
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    protocol::frozen_source_kind_t source_kind = protocol::frozen_source_kind_t::node;
    std::optional<std::string> source_spot_id;
    std::optional<std::pair<std::string, std::uint64_t>> source_actor;
    std::optional<std::vector<std::uint8_t>> source_session_routing_id;
    std::uint64_t source_binding_generation = 0;
    std::uint64_t source_session_sequence = 0;
    // Packet address fence; target remains the exact native mailbox owner.
    std::uint64_t requested_authority_owner_generation = 0;
    std::uint64_t requested_object_generation = 0;
    bool direct_actor_message = false;
    bool direct_bound_session_send = false;
    bool disconnect_notification = false;
};

struct accepted_record_authority_t
{
    protocol::request_source_fence_t source;
    std::uint64_t target_owner_lease_generation = 0;
    std::shared_ptr<const committed_target_ingress_t> committed_target;
};

using accepted_record_authority_resolver_t =
  std::function<task_t<std::optional<accepted_record_authority_t>> (
    const accepted_record_authority_query_t &)>;

accepted_record_authority_resolver_t
make_location_store_authority_resolver (zlink::framework::location_repository_t &store);

accepted_record_authority_resolver_t
make_location_store_authority_resolver (zlink::framework::runtime::live_location_reader_t &reader);

// The original carries the mailbox slot credit across each ownership transfer.
using accepted_mailbox_reservation_t = mesh::service_mailbox_settlement_t;

// Immutable values of a claimed original that survive the authority suspension.
// The route and body are shared; the original stays in the canonical slot until take.
struct claimed_ingress_t
{
    std::optional<protocol::service_wire_header_t> service_header;
    std::optional<zlink::message_t> body;
    std::shared_ptr<const mesh::service_application_route_t> application_route;
    std::vector<std::uint8_t> source_routing_id;
    std::uint64_t source_node_generation = 0;
    std::optional<mesh::request_source_t> source_original;
    bool bound_session = false;
    std::size_t body_bytes = 0;
    std::exception_ptr error;

    static claimed_ingress_t prepare (mesh::service_mailbox_record_t &original,
                                      live_location_reader_t *sources = nullptr,
                                      const std::string &mesh_name = {});
};

struct stateful_delivery_t
{
    object_ref_t owner;
    turn_record_t turn;
    protocol::frozen_record_t frozen;
    bool request = false;
    std::shared_ptr<runtime::serial_application_record_t> application_record;

    friend bool operator== (const stateful_delivery_t &left, const stateful_delivery_t &right)
    {
        return std::tie (left.owner, left.turn, left.frozen, left.request)
               == std::tie (right.owner, right.turn, right.frozen, right.request);
    }
};

class raw_stateful_dispatch_t
{
    friend struct raw_stateful_dispatch_test_access_t;

  public:
    raw_stateful_dispatch_t (stateful_object_runtime_t &objects,
                             mesh::raw_mesh_node_owner_t &transport,
                             accepted_record_authority_resolver_t authority_resolver = {});

    void set_local_message_follow_handler (
      std::function<void (const protocol::message_follow_notice_t &)> handler)
    {
        std::lock_guard lock (_mutex);
        _local_message_follow_handler = std::move (handler);
    }

    /* Flow-capture provider (flow-correlation §4): gates whether ingest
     * validates/materializes wire flow fields as flow values. Unset keeps
     * capture on. Set once before dispatch begins. */
    void set_flow_capture_provider (std::function<bool ()> provider) noexcept
    {
        _flow_capture = std::move (provider);
    }

    using bound_session_reply_handler_t =
      std::function<bool (const object_ref_t &,
                          const protocol::frozen_record_t &,
                          const runtime::admitted_bound_session_reply_target_t &,
                          mesh::service_mailbox_record_t,
                          std::optional<protocol::application_payload_t>)>;
    void set_bound_session_reply_handler (bound_session_reply_handler_t handler)
    {
        std::lock_guard lock (_mutex);
        _bound_session_reply_handler = std::move (handler);
    }

    // Relocation §4.2. A slot or an owned infrastructure input observes the seal at
    // admission. An application original taken by the cut keeps its earlier position.
    using ingress_original_t =
      std::variant<mesh::service_mailbox_t::claim_handle_t, mesh::service_mailbox_record_t>;
    task_t<stateful_error_t>
    ingest_claimed (object_ref_t owner,
                    ingress_original_t original,
                    std::optional<retained_relocation_source_t> retained,
                    std::optional<claimed_ingress_t> prepared = std::nullopt,
                    object_ref_t *accepted_owner = nullptr);
    task_t<std::pair<stateful_error_t, std::optional<accepted_record_authority_t>>>
    accepted_actor_authority (object_ref_t owner,
                              protocol::actor_message_header_t header,
                              std::vector<std::uint8_t> source_node_routing_id,
                              std::uint64_t source_node_generation,
                              std::optional<mesh::request_source_t> source_original,
                              bool bound_session_routed,
                              std::optional<retained_relocation_source_t> retained,
                              const protocol::application_payload_t *request = nullptr) const;
    task_t<std::pair<stateful_error_t, std::optional<accepted_record_authority_t>>>
    accepted_spot_authority (object_ref_t owner,
                             protocol::spot_message_header_t header,
                             std::vector<std::uint8_t> source_node_routing_id,
                             std::uint64_t source_node_generation,
                             std::optional<mesh::request_source_t> source_original,
                             std::optional<retained_relocation_source_t> retained) const;
    task_t<bool> forward_accepted (object_ref_t owner,
                                   turn_record_t turn,
                                   std::vector<std::uint8_t> target_routing_id,
                                   std::uint64_t target_generation,
                                   std::uint64_t target_lease_generation,
                                   std::chrono::milliseconds window,
                                   std::optional<std::uint64_t> target_authority_generation);
    std::pair<stateful_error_t, std::optional<stateful_delivery_t>>
    try_claim (const object_ref_t &owner,
               std::function<void ()> *before_application_handler = nullptr,
               std::string *stable_type = nullptr);
    // The claim's outputs travel in its result, so a ready claim needs no caller frame.
    struct owner_delivery_t
    {
        stateful_error_t error = stateful_error_t::none;
        std::optional<stateful_delivery_t> delivery;
        std::function<void ()> before_application_handler;
        std::string stable_type;
    };
    task_t<owner_delivery_t> try_claim_async (object_ref_t owner);
    task_t<stateful_error_t> transfer_application_claim_async (object_ref_t owner,
                                                               std::uint64_t sequence);
    using relocated_failure_t = std::function<bool (std::uint32_t, std::uint32_t)>;
    // taken receives the original when this admission takes it; its caller replies from
    // it when the turn is not accepted. The original's mailbox credit returns here.
    task_t<stateful_error_t> accept_local (
      const object_ref_t &owner,
      std::shared_ptr<runtime::serial_application_record_t> application_record,
      ingress_original_t original,
      std::optional<mesh::service_mailbox_record_t> &taken,
      std::function<bool (const std::optional<protocol::application_payload_t> &)> terminal,
      const committed_target_ingress_t *committed_target = nullptr,
      relocated_failure_t failure_terminal = {},
      std::function<bool ()> claim_admission = {});
    task_t<stateful_error_t>
    complete_async (const stateful_delivery_t &delivery,
                    std::optional<protocol::application_payload_t> reply = std::nullopt);
    // Transfer returns the native active claim while its request remains pending.
    stateful_error_t release_application_claim (const object_ref_t &owner);
    stateful_error_t transfer_application_claim (const object_ref_t &owner, std::uint64_t sequence);
    stateful_error_t complete (const stateful_delivery_t &delivery,
                               std::optional<protocol::application_payload_t> reply = std::nullopt);
    stateful_error_t
    complete (const stateful_delivery_t &delivery,
              std::optional<protocol::application_payload_t> reply,
              const std::shared_ptr<runtime::serial_application_record_t> &accepted_record);
    task_t<stateful_error_t> stage_relocated (
      const object_ref_t &owner,
      turn_record_t turn,
      std::function<bool (const std::optional<protocol::application_payload_t> &)> terminal,
      const relocation_restore_identity_t *temporary = nullptr,
      object_ref_t *accepted_owner_out = nullptr);
    task_t<bool>
    complete_relocated_source_async (const object_ref_t &owner,
                                     std::uint64_t sequence,
                                     const protocol::reply_relay_t &relay,
                                     const std::optional<protocol::application_payload_t> &reply,
                                     bool bound_session_replied = false);
    stateful_error_t discard_pending (const object_ref_t &owner);
    void release_relocated_payloads (const object_ref_t &owner,
                                     const std::vector<turn_record_t> &committed);
    /* The expired-owner relocation terminal (28 §4.4): each pending request
     * of the owner gets one Unavailable terminal on its original reply
     * route, then every pending record is dropped as by discard_pending. */
    stateful_error_t fail_pending_unavailable (const object_ref_t &owner);
    stateful_error_t discard_pending (const object_ref_t &owner, std::uint64_t sequence);

  private:
    struct delivery_key_t
    {
        object_kind_t kind;
        std::string key;
        std::uint64_t sequence;

        bool operator< (const delivery_key_t &other) const noexcept;
    };

    struct pending_delivery_t
    {
        object_ref_t owner;
        // Terminal identity only. The native turn retains the accepted body
        // and canonical bytes; claim reads its dispatch view from that owner.
        protocol::frozen_record_t frozen;
        mesh::service_mailbox_record_t transport;
        bool request = false;
        std::function<bool (const std::optional<protocol::application_payload_t> &)>
          relocated_terminal;
        relocated_failure_t relocated_failure;
        accepted_mailbox_reservation_t mailbox_claim;
        bool relocated_completing = false;
    };

    std::pair<stateful_error_t, std::optional<stateful_delivery_t>>
    claim_turn (const object_ref_t &owner,
                turn_record_t turn,
                std::function<void ()> *before_application_handler);
    accepted_mailbox_reservation_t take_claim_reservation (const object_ref_t &owner,
                                                           std::uint64_t sequence);
    stateful_error_t complete_with_claim (
      const stateful_delivery_t &delivery,
      std::optional<protocol::application_payload_t> reply,
      const std::function<stateful_error_t ()> &release_claim,
      const runtime::admitted_bound_session_reply_target_t *admitted_reply_target = nullptr);
    task_t<std::pair<stateful_error_t, std::optional<accepted_record_authority_t>>>
    resolve_accepted_authority (accepted_record_authority_query_t query,
                                std::uint64_t target_owner_lease_generation,
                                std::optional<retained_relocation_source_t> retained) const;
    stateful_error_t discard_owner_pending (const object_ref_t &owner, bool reply_unavailable);
    static bool matches_application_route (const object_ref_t &owner,
                                           const protocol::actor_route_fence_t &route);
    static bool matches_application_route (const object_ref_t &owner,
                                           const protocol::spot_route_fence_t &route);
    static delivery_key_t delivery_key (const object_ref_t &owner, std::uint64_t sequence);
    // Values the lane turn of one ingress admission returns to its caller.
    struct ingress_admission_t
    {
        bool registered = false;
        delivery_key_t pending_key{};
        bool inserted_sequence = false;
        bool trace_admitted = false;
        std::optional<protocol::application_payload_t> admitted_application;
        bool admitted_request = false;
        protocol::wire_operation_id_t admitted_operation{};
        // The pending entry of a taken original this admission did not accept.
        std::optional<pending_delivery_t> rejected;
    };
    // Relocation flow §4.2: take moves the original into pending in the state-lane turn
    // that places the turn and reports whether its owner's seal cut preceded the take; it
    // returns false when the original is gone.
    template <class Take>
    auto admit_accepted_ingress (turn_record_t &turn,
                                 pending_delivery_t &pending,
                                 Take &take,
                                 stateful_error_t collision_error,
                                 ingress_admission_t &admission);
    template <class Take>
    task_t<stateful_error_t>
    commit_accepted_ingress (const object_ref_t &owner,
                             turn_record_t turn,
                             pending_delivery_t pending,
                             Take take,
                             stateful_error_t collision_error,
                             ingress_admission_t &admission,
                             const committed_target_ingress_t *committed_target,
                             object_ref_t *accepted_owner_out = nullptr);
    stateful_error_t register_accepted_ingress (const object_ref_t &owner,
                                                turn_record_t &turn,
                                                pending_delivery_t &pending,
                                                stateful_error_t collision_error,
                                                ingress_admission_t &admission) noexcept;
    stateful_error_t finish_accepted_ingress (const object_ref_t &owner,
                                              stateful_object_runtime_t::enqueue_outcome_t outcome,
                                              ingress_admission_t &admission);

    bool capture_flow () const { return !_flow_capture || _flow_capture (); }

    stateful_object_runtime_t *_objects;
    mesh::raw_mesh_node_owner_t *_transport;
    std::function<bool ()> _flow_capture;
    std::function<void (const protocol::message_follow_notice_t &)> _local_message_follow_handler;
    bound_session_reply_handler_t _bound_session_reply_handler;
    accepted_record_authority_resolver_t _authority_resolver;
    std::mutex _mutex;
    std::map<std::pair<object_kind_t, std::string>, std::uint64_t> _next_sequence;
    std::map<delivery_key_t, pending_delivery_t> _pending;
    std::map<delivery_key_t, object_ref_t> _discarding_owners;
};

enum class raw_relocation_replay_result_t
{
    no_data,
    applied,
    ack_ignored,
    not_registered,
    stale_fence,
    sequence_gap,
    restore_failed,
    transport_failed,
    terminal_received,
    terminal_duplicate,
    relay_acknowledged,
    persistence_failed,
    invalid
};

struct raw_relocation_target_registration_t
{
    protocol::relocation_id_t relocation;
    std::uint64_t target_attempt_generation = 0;
    protocol::relocation_coordinator_fence_t coordinator;
    std::vector<std::uint8_t> relocation_source_node_routing_id;
    std::uint64_t relocation_source_node_generation = 0;
    protocol::relocation_object_t object;
    // Stage may consume the data only on success. Rollback receives it after failure or throw.
    std::function<bool (protocol::relocation_data_t &)> stage;
    std::function<void (const protocol::relocation_data_t &)> rollback;
};

enum class raw_relocation_delivery_t
{
    ready,
    retry,
    source_lease_expired,
    already_confirmed
};

struct raw_relocation_terminal_target_registration_t
{
    protocol::reply_relay_t relay;
    protocol::request_source_fence_t request_source;
    std::optional<protocol::application_payload_t> application_reply;
    std::function<bool (protocol::reply_relay_ack_status_t)> persist_ack;
    std::function<bool ()> persist_source_lease_expiry;
    std::function<raw_relocation_delivery_t (
      const protocol::reply_relay_t &,
      const std::optional<protocol::application_payload_t> &,
      std::shared_ptr<const std::vector<std::vector<std::uint8_t>>> &,
      bool)>
      prepare_delivery;
    std::function<bool ()> binding_turn = {};
};

class raw_relocation_replay_coordinator_t
{
  public:
    using clock_t = std::chrono::steady_clock;
    explicit raw_relocation_replay_coordinator_t (
      mesh::raw_mesh_node_owner_t &transport,
      std::chrono::milliseconds relay_retry_interval = std::chrono::seconds (1));

    /* Flow-capture provider (flow-correlation §4): gates whether replayed
     * reply payloads validate/materialize wire flow fields as flow values.
     * Unset keeps capture on. Set once before replay begins. */
    void set_flow_capture_provider (std::function<bool ()> provider) noexcept
    {
        _flow_capture = std::move (provider);
    }

    bool register_target (raw_relocation_target_registration_t registration);
    bool unregister_target (const protocol::relocation_id_t &relocation,
                            std::uint64_t target_attempt_generation,
                            const protocol::relocation_object_t &object);
    bool register_terminal_target (raw_relocation_terminal_target_registration_t registration);
    void resume_terminal_relay (const protocol::relocation_id_t &relocation,
                                const protocol::wire_operation_id_t &operation,
                                const protocol::request_source_fence_t &source);
    // True when a relay retry may be due at now. The
    // coordinator keeps an early bound of its next due instant (spec 08
    // section 4.2), so a rotation with nothing due enters no lane.
    bool due (clock_t::time_point now) const noexcept;
    task_t<std::size_t> retry_terminal_relays (clock_t::time_point now);
    std::optional<clock_t::time_point> next_activity () const;
    bool
    confirm_terminal_source_lease_expired (const protocol::relocation_id_t &relocation,
                                           const protocol::wire_operation_id_t &operation,
                                           const protocol::request_source_fence_t &exact_source);
    std::size_t pending_terminal_relays () const;
    std::size_t terminal_retained_bytes () const;
    task_t<raw_relocation_replay_result_t> process (const mesh::service_mailbox_record_t &record);

  private:
    struct key_t
    {
        protocol::relocation_id_t relocation;
        std::uint64_t target_attempt_generation = 0;
        protocol::relocation_object_t object;
        bool operator< (const key_t &other) const noexcept;
    };
    struct target_activity_guard_t
    {
        raw_relocation_replay_coordinator_t *owner = nullptr;
        key_t target;
        bool active = false;

        target_activity_guard_t (raw_relocation_replay_coordinator_t *owner, key_t target) noexcept;
        ~target_activity_guard_t () noexcept;
        void activate () noexcept { active = true; }
    };
    struct target_state_t
    {
        raw_relocation_target_registration_t registration;
        std::size_t active_stages = 0;
        bool closing = false;
        bool removing = false;
    };
    struct terminal_key_t
    {
        protocol::relocation_id_t relocation;
        protocol::wire_operation_id_t operation;
        bool operator< (const terminal_key_t &other) const noexcept;
    };
    struct terminal_target_key_t
    {
        terminal_key_t request;
        protocol::request_source_fence_t source;
        bool operator< (const terminal_target_key_t &other) const noexcept;
    };
    struct terminal_target_state_t
    {
        std::shared_ptr<raw_relocation_terminal_target_registration_t> registration;
        std::size_t retained_bytes = 0;
        clock_t::time_point next_retry{};
        bool acknowledging = false;
    };
    using terminal_targets_t = std::map<terminal_target_key_t, terminal_target_state_t>;
    std::function<bool ()> erase_terminal_target_on_lane (terminal_targets_t::iterator target);

    static key_t key (const protocol::relocation_id_t &relocation,
                      std::uint64_t target_attempt_generation,
                      const protocol::relocation_object_t &object);
    void release_target_activity (const key_t &target) noexcept;
    raw_relocation_replay_result_t process_data (const mesh::service_mailbox_record_t &record,
                                                 protocol::relocation_data_t &data);
    task_t<raw_relocation_replay_result_t>
    process_reply_relay (const mesh::service_mailbox_record_t &record,
                         const protocol::reply_relay_t &relay);
    task_t<raw_relocation_replay_result_t>
    process_reply_relay_ack (const mesh::service_mailbox_record_t &record,
                             const protocol::reply_relay_ack_t &ack);
    static terminal_key_t terminal_key (const protocol::relocation_id_t &relocation,
                                        const protocol::wire_operation_id_t &operation);

    bool capture_flow () const { return !_flow_capture || _flow_capture (); }

    mesh::raw_mesh_node_owner_t *_transport;
    std::function<bool ()> _flow_capture;

    mutable state_lane_t _lane;
    std::mutex _activity_wait_mutex;
    std::condition_variable _activity_changed;
    std::map<key_t, target_state_t> _targets;
    terminal_targets_t _terminal_targets;
    std::size_t _terminal_retained_bytes = 0;
    std::chrono::milliseconds _relay_retry_interval;
    // Earliest instant a retry can be due, written on the lane by the
    // scan; a lane turn that can make work due earlier resets it to due_now.
    static constexpr clock_t::rep due_now = std::numeric_limits<clock_t::rep>::min ();
    static constexpr clock_t::rep never_due = std::numeric_limits<clock_t::rep>::max ();
    mutable std::atomic<clock_t::rep> _next_due{due_now};
    void publish_next_due_on_lane () const;
    task_t<std::size_t> retry_due_terminal_relays (clock_t::time_point now);
};

} // namespace zlink::framework::runtime::stateful
