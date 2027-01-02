/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include "runtime/stateful/outbound_turn.hpp"

#include <zlink/framework/contracts/dispatch/execution.hpp>
#include "runtime/execution/state_lane.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/diagnostics/dispatch_events.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <vector>

namespace zlink::framework::runtime::stateful
{

// Borrowed by the writer until the Session owner awaits its terminal.
struct stream_push_diagnostics_t
{
    std::span<const std::uint8_t> source_node_rid;
    std::optional<message_flow_reason_t> drop_reason;
};

struct stream_connection_t
{
    std::string connection_id;
    std::uint64_t connection_generation = 0;
    std::optional<zlink::routing_id_t> owner_node_rid;
    std::uint64_t owner_node_generation = 0;

    friend bool operator== (const stream_connection_t &, const stream_connection_t &) = default;
};

struct stream_binding_t
{
    stream_connection_t connection;
    std::uint64_t binding_generation = 0;
    object_ref_t actor;
    std::uint64_t target_node_generation = 0;
    std::uint64_t owner_lease_generation = 0;

    friend bool operator== (const stream_binding_t &, const stream_binding_t &) = default;
};

struct stream_outbound_order_entry_t
{
    std::uint64_t token = 0;
    std::shared_ptr<task_completion_source_t<void>> ready;
    std::function<void ()> on_ready;
};

struct stream_outbound_order_state_t
{
    std::mutex mutex;
    std::deque<stream_outbound_order_entry_t> queue;
    std::uint64_t next_token = 1;
    bool retired = false;
    bool draining = false;
    std::deque<std::pair<std::shared_ptr<task_completion_source_t<void>>, std::function<void ()>>>
      ready_notifications;
};

struct stream_ingress_drain_t
{
    std::map<std::pair<std::uint64_t, std::uint64_t>, task_completion_source_t<void>> active;
    // A Close only blocks reliable pushes once it has taken its turn.
    using completions_t = std::vector<std::function<void ()>>;
    using push_t = std::function<void (const stream_binding_t *, completions_t &)>;
    std::size_t close_turns = 0;
    std::vector<push_t> deferred_pushes;
    bool accepts_ingress = true;
    bool accepts_completion = true;
    std::shared_ptr<stream_outbound_order_state_t> outbound_order =
      std::make_shared<stream_outbound_order_state_t> ();
};

struct stream_dispatch_t
{
    stream_binding_t binding;
    std::uint64_t inbound_sequence = 0;
    std::shared_ptr<stream_ingress_drain_t> drain;
};

struct stream_barrier_t
{
    std::uint64_t token = 0;
    object_ref_t actor;
};

using stream_relay_delivery_t =
  // A failure value requests diagnostics only; delivery/settlement is not repeated.
  std::function<task_t<void> (
    std::optional<stream_dispatch_t>, message_flow_reason_t, std::optional<result_t<void>>)>;

struct stream_held_relay_t
{
    stream_dispatch_t dispatch;
    stream_relay_delivery_t deliver;
};

struct stream_route_admission_t
{
    stateful_error_t error = stateful_error_t::none;
    std::optional<stream_binding_t> binding;
    std::uint64_t last_accepted_sequence = 0;
};

struct stream_route_seal_admission_t
{
    stateful_error_t error = stateful_error_t::none;
    std::optional<stream_binding_t> binding;
    stream_barrier_t barrier;
    std::uint64_t last_accepted_sequence = 0;
    protocol::pb::SessionSealResult seal_result = protocol::pb::SESSION_SEAL_RESULT_SEALED;
};

struct stream_close_result_t
{
    bool closed = false;
    std::vector<stream_binding_t> bindings;
    operator bool () const noexcept { return closed; }
};

class stream_session_registry_t
{
    friend struct stream_session_registry_test_access_t;

  public:
    using authority_resolver_t = std::function<std::optional<object_ref_t> (const std::string &)>;
    using binding_publish_t = std::function<stateful_error_t (const stream_binding_t &)>;

    explicit stream_session_registry_t (authority_resolver_t resolver,
                                        std::function<void ()> activity_handler = {});
    ~stream_session_registry_t () noexcept;

    static std::string connection_key (const zlink::routing_id_t &rid) { return rid.to_hex (); }

    stream_connection_t open (std::string connection_id,
                              std::function<void ()> close_connection = {},
                              std::optional<zlink::routing_id_t> owner_node_rid = {},
                              std::uint64_t owner_node_generation = 0,
                              std::function<task_t<void> ()> physical_close = {});
    stream_close_result_t close (const stream_connection_t &connection);
    task_t<void> close_current (
      protocol::bound_session_close_t request,
      protocol::retired_bound_session_route_fence_t owner,
      std::function<bool ()> request_pending = [] { return true; },
      std::optional<task_t<void>> outbound_ready = std::nullopt,
      std::shared_ptr<void> outbound_ticket = nullptr);
    task_t<std::shared_ptr<task_t<void>>> admit_close_current (
      protocol::bound_session_close_t request,
      protocol::retired_bound_session_route_fence_t owner,
      std::function<bool ()> request_pending = [] { return true; },
      std::optional<task_t<void>> outbound_ready = std::nullopt,
      std::shared_ptr<void> outbound_ticket = nullptr,
      bool wait_for_active_ingress = true);
    task_t<void>
    admit_unbound_current (protocol::bound_session_unbound_t request,
                           protocol::retired_bound_session_route_fence_t owner,
                           std::function<task_t<void> (const stream_binding_t &)> on_unbound = {},
                           std::optional<task_t<void>> outbound_ready = std::nullopt,
                           std::shared_ptr<void> outbound_ticket = nullptr);

    std::vector<stream_binding_t> bindings (const stream_connection_t &connection) const;
    std::pair<stateful_error_t, stream_binding_t> bind (const stream_connection_t &connection,
                                                        const object_ref_t &actor,
                                                        std::uint64_t target_node_generation = 0,
                                                        std::uint64_t owner_lease_generation = 0);
    std::pair<stateful_error_t, stream_binding_t>
    bind_remote (const stream_connection_t &connection,
                 const object_ref_t &verified_actor,
                 std::uint64_t target_node_generation,
                 std::uint64_t owner_lease_generation,
                 binding_publish_t publish = {},
                 std::uint64_t binding_generation = 0);
    stateful_error_t begin_bind (const stream_connection_t &connection,
                                 const std::string &actor_id,
                                 std::uint64_t object_generation,
                                 std::uint64_t binding_generation);
    void cancel_bind (const stream_connection_t &connection,
                      const std::string &actor_id,
                      std::uint64_t binding_generation);
    std::pair<stateful_error_t, std::optional<stream_binding_t>>
    unbind (const stream_binding_t &binding);
    /* Restores a binding that was displaced by a later bind operation. This
     * is an internal transaction-compensation step for a failed owner-layer
     * route update; it does not create a new binding generation. */
    stateful_error_t restore (const stream_binding_t &binding);
    std::pair<stateful_error_t, std::optional<stream_dispatch_t>>
    admit_inbound (const stream_binding_t &binding);
    std::pair<stateful_error_t, std::optional<stream_dispatch_t>>
    admit_inbound (const std::string &connection_id,
                   std::uint64_t binding_generation,
                   const std::string &actor_id,
                   std::uint64_t expected_sequence,
                   std::chrono::milliseconds timeout,
                   std::function<stream_relay_delivery_t ()> retain = {});
    stateful_error_t complete_inbound (const stream_dispatch_t &dispatch);
    std::pair<stateful_error_t, stream_barrier_t> try_seal_actor (const object_ref_t &actor);
    stateful_error_t abort_barrier (const stream_barrier_t &barrier);
    stateful_error_t commit_barrier (const stream_barrier_t &barrier, const object_ref_t &target);
    stream_route_seal_admission_t seal_remote_route (const std::string &connection_id,
                                                     std::uint64_t binding_generation,
                                                     const std::string &actor_id,
                                                     std::uint64_t object_generation,
                                                     std::uint64_t expected_owner_lease_generation);
    task_t<stream_route_seal_admission_t>
    seal_remote_route (const std::string &connection_id,
                       std::uint64_t binding_generation,
                       const std::string &actor_id,
                       std::uint64_t object_generation,
                       std::uint64_t expected_owner_lease_generation,
                       protocol::relocation_id_t relocation);
    void abort_remote_route_seal (const std::string &connection_id,
                                  std::uint64_t binding_generation,
                                  const std::string &actor_id,
                                  std::uint64_t object_generation,
                                  protocol::relocation_id_t relocation);
    bool remote_route_seal_ready (const stream_barrier_t &barrier) const;
    bool close_remote_route_seal (const stream_barrier_t &barrier);
    bool remote_route_sealed (const std::string &actor_id) const;
    /* Session-Actor binding §5/§8.1: validate and start submission against the
     * current Session-owned binding together. Await transport completion outside the lane.
     * report_transport_drop applies after the binding check accepts the push. */
    template <typename Submit>
    task_t<result_t<void>> submit_outbound (const std::string &actor_id,
                                            std::uint64_t object_generation,
                                            std::uint64_t binding_generation,
                                            const dispatch_options_t &dispatch,
                                            const Submit &submit,
                                            std::span<const std::uint8_t> source_node_rid = {},
                                            bool report_transport_drop = true,
                                            bool wait_for_close = true)
    {
        return submit_outbound (
          actor_id, object_generation, binding_generation, dispatch, &submit,
          [] (const void *context, const stream_binding_t &binding, auto *diagnostics) {
              return (*static_cast<const Submit *> (context)) (binding, diagnostics);
          },
          {source_node_rid, std::nullopt}, report_transport_drop, wait_for_close);
    }
    void drop_held_relays (message_flow_reason_t reason);
    /* Internal projection hook. commit_remote_route runs it after the
     * aggregate commits but before the state lane publishes that aggregate to
     * readers. It must not re-enter this registry; hook failure cannot veto or
     * roll back the committed route. */
    using route_terminal_commit_t = std::function<bool (const stream_route_admission_t &)>;
    stream_route_admission_t commit_remote_route (const std::string &connection_id,
                                                  std::uint64_t binding_generation,
                                                  const std::string &actor_id,
                                                  std::uint64_t object_generation,
                                                  object_ref_t target,
                                                  std::uint64_t target_node_generation,
                                                  std::uint64_t target_owner_lease_generation,
                                                  route_terminal_commit_t commit_terminal = {});
    stream_route_admission_t
    acknowledge_remote_abort (const std::string &connection_id,
                              std::uint64_t binding_generation,
                              const std::string &actor_id,
                              std::uint64_t object_generation,
                              route_terminal_commit_t commit_terminal = {});
    bool try_seal_all ();
    void release_all () noexcept;
    void force_close_all () noexcept;
    bool is_current (const stream_binding_t &binding) const;
    std::optional<stream_binding_t> current_binding (const std::string &actor_id) const;

    // Session-Actor binding §5: reserve wire-ordered outbound turns on the
    // Session owner so 56/33 replies, 49 pushes, and 54 close submit to Core
    // STREAM in wire arrival order.
    std::pair<task_t<void>, std::shared_ptr<void>>
    reserve_outbound_slot (const std::string &actor_id,
                           std::uint64_t object_generation,
                           std::uint64_t binding_generation);
    std::pair<bool, outbound_turn_t> reserve_reply_turn (const std::string &actor_id,
                                                         std::uint64_t object_generation,
                                                         std::uint64_t binding_generation,
                                                         const deferred_reply_t &defer);
    std::pair<bool, std::shared_ptr<void>> reserve_outbound_turn (const std::string &actor_id,
                                                                  std::uint64_t object_generation,
                                                                  std::uint64_t binding_generation,
                                                                  std::function<void ()> on_ready);

  private:
    using outbound_submit_t = task_t<void> (*) (const void *,
                                                const stream_binding_t &,
                                                stream_push_diagnostics_t *);
    struct pending_close_result_t;
    struct outbound_reservation_t
    {
        bool immediate = true;
        std::shared_ptr<task_completion_source_t<void>> ready;
        std::shared_ptr<void> ticket;
    };
    enum class close_phase_t
    {
        reserve,
        preassigned,
        ready
    };
    struct close_step_t
    {
        outbound_reservation_t turn;
        std::shared_ptr<task_t<void>> active;
        std::shared_ptr<task_t<void>> close;
        std::shared_ptr<task_completion_source_t<std::shared_ptr<pending_close_result_t>>> pending;
        std::shared_ptr<stream_ingress_drain_t> drain;
    };
    struct pending_push_result_t
    {
        std::shared_ptr<task_t<void>> submitted;
        std::exception_ptr failure;
        std::shared_ptr<const std::string> matched_session;
        bool stale = false;
    };
    struct pending_close_result_t
    {
        std::optional<close_step_t> step;
        std::exception_ptr failure;
    };
    task_t<result_t<void>> submit_outbound (const std::string &actor_id,
                                            std::uint64_t object_generation,
                                            std::uint64_t binding_generation,
                                            const dispatch_options_t &dispatch,
                                            const void *context,
                                            outbound_submit_t submit,
                                            stream_push_diagnostics_t push_diagnostics,
                                            bool report_transport_drop,
                                            bool wait_for_close);
    struct session_binding_aggregate_t
    {
        stream_binding_t binding;
        std::uint64_t next_inbound_sequence = 1;
        std::size_t pending_closes = 0;
        std::shared_ptr<stream_ingress_drain_t> ingress_drain =
          std::make_shared<stream_ingress_drain_t> ();
        std::optional<std::uint64_t> barrier_token;
        std::deque<stream_held_relay_t> held_relays;
    };

    struct connection_state_t
    {
        stream_connection_t connection;
        std::map<std::string, session_binding_aggregate_t> bindings;
        std::function<void ()> close_connection;
        std::function<task_t<void> ()> physical_close;
        std::shared_ptr<const std::string> diagnostic_id;
        bool closing = false;
    };

    struct actor_binding_locator_t
    {
        stream_connection_t connection;
        std::uint64_t binding_generation = 0;
    };

    struct pending_submission_t
    {
        using completion_list_t = stream_ingress_drain_t::completions_t;
        using operation_t = stream_ingress_drain_t::push_t;
        struct operation_record_t
        {
            operation_t invoke;
            std::optional<protocol::relocation_id_t> relocation;
        };
        stream_connection_t connection;
        std::uint64_t object_generation = 0;
        std::vector<operation_record_t> operations;
    };

    static bool exact_actor (const object_ref_t &left, const object_ref_t &right);
    std::pair<stateful_error_t, stream_binding_t>
    bind_verified (const stream_connection_t &connection,
                   const object_ref_t &actor,
                   std::uint64_t target_node_generation,
                   std::uint64_t owner_lease_generation,
                   binding_publish_t publish = {},
                   std::uint64_t binding_generation = 0);
    session_binding_aggregate_t *current_aggregate_unlocked (const std::string &actor_id);
    close_step_t close_step_unlocked (const protocol::bound_session_close_t &request,
                                      const protocol::retired_bound_session_route_fence_t &owner,
                                      bool wait_for_active_ingress,
                                      const std::shared_ptr<stream_ingress_drain_t> &claimed,
                                      close_phase_t phase);
    task_t<close_step_t> request_close_step (protocol::bound_session_close_t request,
                                             protocol::retired_bound_session_route_fence_t owner,
                                             std::string session_rid,
                                             std::function<bool ()> request_pending,
                                             bool wait_for_active_ingress,
                                             std::shared_ptr<stream_ingress_drain_t> claimed = {},
                                             close_phase_t phase = close_phase_t::reserve);
    task_t<void> finish_close_current (protocol::bound_session_close_t request,
                                       protocol::retired_bound_session_route_fence_t owner,
                                       std::string session_rid,
                                       std::function<bool ()> request_pending,
                                       close_step_t step,
                                       std::optional<task_t<void>> outbound_ready,
                                       std::shared_ptr<void> outbound_ticket,
                                       bool wait_for_active_ingress);
    const session_binding_aggregate_t *
    current_aggregate_unlocked (const std::string &actor_id) const;
    static std::vector<stream_held_relay_t>
    take_held_relays_unlocked (session_binding_aggregate_t &aggregate);
    void start_held_relay_drain (std::string actor_id);
    stream_route_admission_t finish_remote_route (const std::string &actor_id,
                                                  stream_route_admission_t admission,
                                                  std::exception_ptr hook_error);
    stream_route_seal_admission_t
    seal_remote_route_unlocked (const std::string &connection_id,
                                std::uint64_t binding_generation,
                                const std::string &actor_id,
                                std::uint64_t object_generation,
                                std::uint64_t expected_owner_lease_generation);
    task_t<void> drain_held_relays (std::string actor_id, std::uint64_t barrier_token);
    std::shared_ptr<stream_outbound_order_state_t>
    outbound_state (const std::string &actor_id,
                    std::uint64_t object_generation,
                    std::uint64_t binding_generation);
    static outbound_reservation_t
    reserve_outbound_state (std::shared_ptr<stream_outbound_order_state_t> state,
                            std::function<void ()> on_ready,
                            bool create_ready_task);
    outbound_reservation_t reserve_outbound_entry (const std::string &actor_id,
                                                   std::uint64_t object_generation,
                                                   std::uint64_t binding_generation,
                                                   std::function<void ()> on_ready,
                                                   bool create_ready_task);
    bool try_unbind_current_unlocked (const std::string &session_rid,
                                      const protocol::bound_session_unbound_t &request,
                                      std::optional<stream_binding_t> &removed,
                                      std::shared_ptr<stream_ingress_drain_t> &retired_drain,
                                      std::vector<stream_held_relay_t> &discarded);
    void notify_changed () noexcept;

    authority_resolver_t _resolver;
    const std::function<void ()> _activity_handler;

    mutable state_lane_t _lane;
    std::mutex _changed_mutex;
    std::condition_variable _changed;
    std::atomic_uint64_t _changed_generation = 0;
    std::map<std::string, connection_state_t> _connections;
    std::map<std::string, std::uint64_t> _last_connection_generation;
    std::map<std::string, actor_binding_locator_t> _actor_bindings;
    std::map<std::pair<std::string, std::uint64_t>, pending_submission_t> _pending_bindings;
    std::map<std::uint64_t, object_ref_t> _barriers;
    std::uint64_t _next_binding_generation = 1;
    std::uint64_t _next_barrier_token = 1;
    bool _all_sealed = false;
};

} // namespace zlink::framework::runtime::stateful
