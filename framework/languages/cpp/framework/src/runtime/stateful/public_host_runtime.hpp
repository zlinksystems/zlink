/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include "runtime/locations/spot_route_version.hpp"

#include "runtime/foundation/operation_registry.hpp"
#include "runtime/configuration/request_defaults.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/instance_spot_metrics.hpp"
#include "runtime/dispatch/application_record.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/dispatch/receive_batch_budget.hpp"
#include "runtime/dispatch/blocking_task.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/object_creation.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/operations/exactly_once_table.hpp"
#include "runtime/operations/call_id.hpp"
#include "runtime/diagnostics/instance_spot_metrics.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Sockets/results.hpp>
#include <zlink/framework/contracts/actors/actor.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>
#include <zlink/framework/contracts/channels/call.hpp>
#include <zlink/framework/contracts/errors/result.hpp>
#include <zlink/framework/contracts/locations/options.hpp>

#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include <zlink/framework/contracts/locations/stores.hpp>

#include <chrono>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace zlink::framework::runtime
{
class live_location_reader_t;
class unconfirmed_reservation_tracker_t;
struct serial_application_target_t;
}

namespace zlink::framework::runtime::stateful
{
class raw_relocation_replay_coordinator_t;
}

namespace zlink::framework::detail
{
class delay_owner_t;
class spot_node_runtime_t;
}

namespace zlink::framework::runtime::host
{
// Test-only access to the relocation terminal state (defined by unit tests).
class public_host_runtime_t;
struct public_host_runtime_test_access_t;
struct application_claim_batch_t;

namespace relocation_detail
{

template <typename Key, typename Request, typename Terminal> class terminal_journal_t
{
  public:
    using clock_t = std::chrono::steady_clock;

    enum class admission_kind_t
    {
        admitted,
        replay,
        pending,
        conflicting
    };

    struct admission_t
    {
        admission_kind_t kind = admission_kind_t::admitted;
        std::optional<Terminal> terminal;
    };

    explicit terminal_journal_t (clock_t::duration replay_retention) :
        _replay_retention (replay_retention)
    {
    }

    admission_t try_begin (const Key &key, const Request &request, clock_t::time_point now)
    {
        prune_safe (now);
        const auto found = _records.find (key);
        if (found != _records.end ()) {
            if (found->second.request != request)
                return {admission_kind_t::conflicting, std::nullopt};
            if (found->second.terminal)
                return {admission_kind_t::replay, found->second.terminal};
            return {admission_kind_t::pending, std::nullopt};
        }
        _records.emplace (key, record_t{request});
        return {admission_kind_t::admitted, std::nullopt};
    }

    bool
    complete (const Key &key, const Request &request, Terminal terminal, clock_t::time_point now)
    {
        const auto found = _records.find (key);
        if (found == _records.end () || found->second.request != request)
            return false;
        if (found->second.terminal)
            return *found->second.terminal == terminal;
        found->second.terminal = std::move (terminal);
        found->second.safe_after = now + _replay_retention;
        return true;
    }

    void clear () noexcept { _records.clear (); }

    std::size_t size () const noexcept { return _records.size (); }

  private:
    struct record_t
    {
        Request request;
        std::optional<Terminal> terminal;
        clock_t::time_point safe_after{};
    };

    void prune_safe (clock_t::time_point now)
    {
        for (auto found = _records.begin (); found != _records.end ();) {
            if (found->second.terminal && found->second.safe_after <= now)
                found = _records.erase (found);
            else
                ++found;
        }
    }

    clock_t::duration _replay_retention;
    std::map<Key, record_t> _records;
};

} // namespace relocation_detail

using call_id_t = runtime::call_id_t;

using spot_request_completion_t =
  std::function<void (foundation::operation_terminal_t, result_t<std::vector<zlink::message_t>>)>;

using spot_route_fence_resolver_t = std::function<task_t<std::optional<route_fence_t>> (
  zlink::routing_id_t, std::string, std::uint64_t)>;

enum class bound_session_bind_admission_t
{
    ready,
    stale_route,
    actor_not_ready
};

bool bound_session_bind_actor_matches (const protocol::actor_route_fence_t &requested,
                                       const std::optional<stateful::object_ref_t> &local_actor,
                                       const zlink::routing_id_t &local_routing_id,
                                       std::uint64_t local_node_generation) noexcept;

bound_session_bind_admission_t
classify_bound_session_bind_admission (bool local_actor_matches) noexcept;

// Full-vocabulary 1:1 classification of an explicit relocationFailed(53)
// wire failure_code (see public_host_runtime.cpp for the mapping table).
// Not part of the class API — exposed only so the cross-language
// failure-code mapping can be pinned directly by a test.
framework_error_kind_t classify_relocation_failure_code (std::uint32_t wire_code) noexcept;
stateful::relocation_reason_t classify_relocation_failure_reason (std::uint32_t wire_code) noexcept;

// The caller owns the result from before submission. It is not a second
// pending/terminal table: the transport operation registry owns that entry.
struct operation_completion_t
{
    receive_record_t record;
    std::vector<zlink::message_t> parts;
};

struct pending_operation_t
{
    void prepare_for_registration ()
    {
        // A fresh token may already have a completion observer attached.
        // Reusing an assigned output slot starts a new identity/result pair;
        // copies retained by the previous operation keep its original state.
        if (id != call_id_t{})
            *this = pending_operation_t{};
    }

    // `claimed` is the existing registry arbitration result, not a second terminal.
    void receive (result_t<operation_completion_t> physical, bool claimed) const
    {
        if (!receiver)
            return;
        if (claimed)
            receiver (physical);
        else {
            auto published = completion->task ();
            ::zlink::framework::detail::observe_task_terminal (
              published, [deliver = receiver, physical = std::move (physical)] (const auto &) {
                  deliver (physical);
              });
        }
    }

    call_id_t id;
    std::shared_ptr<foundation::operation_registry_t> registry;
    std::shared_ptr<task_completion_source_t<operation_completion_t>> completion =
      std::make_shared<task_completion_source_t<operation_completion_t>> ();
    std::function<void (const result_t<operation_completion_t> &)> receiver;
    // Local replies have typed records rather than service-wire bytes. Only
    // the registry's terminal winner fills this value before dispatcher post.
    std::shared_ptr<operation_completion_t> local_result;
};

struct node_status_t
{
    enum class state_t
    {
        preparing,
        serving,
        draining,
        stopped,
        error
    };

    state_t state = state_t::stopped;
    zlink::routing_id_t node_routing_id = zlink::routing_id_t::from (std::uint32_t{0});
    std::string endpoint;
    std::uint64_t generation = 0;
    /* SafeToShutdown (24 §"State"): true only while no relocation unit
     * this source started still has an open retransmission window. True
     * when no relocation has been initiated. */
    bool safe_to_shutdown = true;

    zlink::routing_id_t routing_id () const;
    std::string local_endpoint () const;
    std::uint64_t lifecycle_generation () const noexcept;
};

struct spot_status_t
{
    std::uint64_t generation = 0;
    std::uint64_t lifecycle_generation () const noexcept;
};

struct host_options_t
{
    mesh::raw_mesh_node_options_t mesh;
    std::string entry_spot_name = "entry";
    std::set<std::string> object_stable_types;
    std::chrono::milliseconds owner_lease_fencing_margin{5'000};
    std::shared_ptr<zlink::context_t> core_context;
    std::chrono::milliseconds session_relocation_seal_timeout =
      zlink::framework::detail::default_session_relocation_seal_timeout;
    std::chrono::milliseconds user_spot_operation_replay_retention = std::chrono::minutes (5);
    std::chrono::milliseconds default_request_timeout = configuration::default_request_timeout;
};

struct user_spot_materialize_result_t
{
    bool accepted = false;
    std::optional<protocol::application_payload_t> application_reply;
    std::function<task_t<void> (bool)> preparation_terminal;
};

struct user_spot_target_t
{
    std::shared_ptr<public_host_runtime_t> node;
    object_creation_t attempt;
};

using user_spot_materializer_t =
  std::function<task_t<user_spot_materialize_result_t> (const user_spot_target_t &,
                                                        const stateful::object_ref_t &,
                                                        const std::string &,
                                                        const std::vector<std::byte> &,
                                                        const std::string &)>;

/* Close step 1 of one authority kind (Spot address messaging §7). An empty
 * `release` means step 1 ended the Close with `result` and left the authority
 * unchanged. Otherwise `Closing` is committed and `release` performs step 4
 * with the same owner and generation fence. Both steps complete when their
 * Location Store operations complete; a caller does not wait for them. */
struct spot_close_commit_t
{
    result_t<bool> result = result_t<bool>::success (false);
    std::function<task_t<bool> ()> release;
    std::function<task_t<authority_snapshot_t> ()> reincarnate;
    std::function<task_t<bool> (const authority_snapshot_t &)> discard_reincarnation;
};
using spot_close_begin_t = std::function<task_t<spot_close_commit_t> ()>;
using spot_close_done_t = std::function<void (result_t<bool>)>;
/* The owner runtime runs a Close for one local User Spot on that Spot's
 * lifecycle lane and reports its result through `done`. */
using user_spot_closer_t = std::function<void (const std::string &,
                                               std::uint64_t,
                                               std::chrono::system_clock::time_point,
                                               spot_close_begin_t,
                                               spot_close_done_t)>;

/* Continues a Close step when `task` completes. `resume` returns the
 * continuation to the Spot lifecycle turn that waits for the step, which
 * returned its turn meanwhile; without it the step continues where the task
 * completes. */
template <typename T, typename Next>
void after_close_step (task_t<T> task, detail::task_scheduler_t resume, Next next)
{
    auto observed = std::make_shared<task_t<T>> (std::move (task));
    detail::observe_task_terminal (
      *observed, [observed, resume = std::move (resume),
                  next = std::move (next)] (const result_t<T> &value) mutable {
          auto run = [next, value] () mutable { next (std::move (value)); };
          if (resume)
              resume (std::move (run));
          else
              run ();
      });
}

/* Close steps 1 and 4 for an authority whose local activation is absent. */
inline void run_authority_close (spot_close_begin_t begin,
                                 spot_close_done_t done,
                                 detail::task_scheduler_t resume)
{
    after_close_step (
      begin (), resume, [done, resume] (result_t<spot_close_commit_t> commit) mutable {
          if (!commit) {
              done (result_t<bool>::failure (detail::failure_kind (commit),
                                             commit.error () ? commit.error ()->what ()
                                                             : "Spot Close step 1 failed"));
              return;
          }
          if (!commit.value ().release) {
              done (commit.value ().result);
              return;
          }
          after_close_step (
            commit.value ().release (), resume,
            [done] (result_t<bool> released) mutable { done (std::move (released)); });
      });
}

struct bound_session_bind_operation_result_t
{
    stateful::stateful_error_t error = stateful::stateful_error_t::none;
    std::optional<protocol::bound_session_replaced_t> replacement;
    std::optional<std::uint32_t> terminal_result;
    std::uint32_t failure_code = protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED;
    std::optional<protocol::stream_bind_reply_tail_t> reply_tail;
};

struct bound_session_operations_t
{
    /* Session-Actor binding §4: the owner token of the Session owner's
     * admitted MeshNode descriptor of that lifecycle that passed the owner
     * lease check, or nullopt when there is none. */
    std::function<task_t<std::optional<location_owner_token_t>> (const zlink::routing_id_t &,
                                                                 std::uint64_t)>
      session_owner;
    std::function<task_t<bound_session_bind_operation_result_t> (
      const protocol::bound_session_bind_t &,
      const zlink::routing_id_t &,
      std::uint64_t,
      const location_owner_token_t &,
      std::function<bool (
        std::uint32_t, std::uint32_t, std::optional<protocol::stream_bind_reply_tail_t>)>)>
      bind;
    std::function<task_t<void> (const protocol::bound_session_send_t &,
                                const stateful::stream_binding_t &,
                                std::pair<detail::stream_header_t, zlink::message_t>,
                                runtime::stateful::stream_push_diagnostics_t *)>
      send;
    std::function<void (const protocol::bound_session_replaced_t &)> replaced;
    std::function<task_t<void> (const stateful::stream_binding_t &)> unbound = {};
    std::function<bool (const protocol::session_relocation_route_t &,
                        const stateful::stream_binding_t &,
                        const stateful::stream_binding_t &)>
      commit_relocation_route;
    std::function<bool (const protocol::session_relocation_route_t &, std::uint64_t)>
      prepare_relocation_target_route;
    std::function<std::function<bool ()> (const std::string &,
                                          std::uint64_t,
                                          const std::string &,
                                          std::uint64_t,
                                          std::function<void ()>)>
      reserve_relocation_reply = {};
    std::function<bool (const std::string &,
                        const std::vector<std::uint8_t> &,
                        const zlink::routing_id_t &,
                        std::uint64_t,
                        std::uint64_t,
                        std::function<task_t<result_t<void>> (std::vector<std::uint8_t>)>,
                        std::function<void (result_t<void>)>)>
      enqueue_bound_session_reply = {};
    std::function<std::optional<protocol::request_source_fence_t> (
      const std::string &,
      std::uint64_t,
      const std::vector<std::uint8_t> &,
      std::uint64_t,
      const std::vector<std::uint8_t> &,
      std::uint64_t)>
      bound_session_send_source = {};
};

using user_spot_create_completion_t =
  std::function<void (foundation::operation_terminal_t,
                      result_t<protocol::user_spot_create_reply_t>,
                      std::optional<protocol::application_payload_t>)>;

struct actor_create_operation_result_t
{
    protocol::actor_create_reply_t reply;
    std::optional<protocol::application_payload_t> application_reply;
    // Set when target owner lease or lifecycle ended before outcome confirmation (§7).
    // Remote transport dispatch suppresses the wire reply completely.
    bool suppress_reply = false;
};

using actor_create_operation_target_completion_t =
  std::function<void (actor_create_operation_result_t)>;

using actor_create_operation_target_t =
  std::function<void (const protocol::actor_create_header_t &,
                      std::vector<std::uint8_t> creation_payload,
                      actor_create_operation_target_completion_t)>;

using actor_create_operation_completion_t =
  std::function<void (foundation::operation_terminal_t,
                      protocol::actor_create_reply_t,
                      std::optional<protocol::application_payload_t>)>;

// actorJoin(28): mirrors actor_create_operation_*_t's shape. The target
// callback runs the real admission (spot lookup, actor factory/type
// resolution, join) and reports the outcome through the completion
// callback, which the host turns into the wire reply via
// _transport->reply_actor_join.
struct actor_join_operation_result_t
{
    // A Store/fence/type failure is a command-20 typed terminal, distinct
    // from the application-level accepted/rejected actorJoin tail.
    std::uint32_t terminal_result = protocol::pb::REQUEST_TERMINAL_RESULT_OK;
    std::uint32_t failure_code = protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED;
    protocol::actor_join_result_t join_result = protocol::actor_join_result_t::rejected;
    std::optional<protocol::actor_join_reply_spot_ref_t> spot;
    std::uint64_t membership_epoch = 0;
    std::uint32_t receive_chunk_limit_bytes = 0;
    std::optional<protocol::application_payload_t> application_reply;
};

using actor_join_operation_target_completion_t =
  std::function<void (actor_join_operation_result_t)>;

using actor_join_operation_target_t =
  std::function<void (const protocol::actor_join_request_t &,
                      std::optional<protocol::application_payload_t>,
                      actor_join_operation_target_completion_t)>;

using user_spot_close_completion_t =
  std::function<void (foundation::operation_terminal_t, protocol::user_spot_close_reply_t)>;

struct session_relocation_seal_result_t
{
    protocol::session_relocation_sealed_t sealed;

    friend bool operator== (const session_relocation_seal_result_t &,
                            const session_relocation_seal_result_t &) = default;
};

using session_relocation_seal_completion_t = std::function<void (
  foundation::operation_terminal_t, std::optional<session_relocation_seal_result_t>)>;

struct instance_spot_activation_result_t
{
    std::uint32_t terminal_result = protocol::pb::REQUEST_TERMINAL_RESULT_OK;
    std::uint32_t failure_code = protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED;
    std::optional<protocol::application_payload_t> application_reply;
    // Releases the accepted application turn only after its reply is handed
    // to the transport. Instance Spot close waits on this terminal.
    std::function<void ()> accepted_turn_terminal;
    // Preserve the original failure and receive flow alongside the wire classification.
    std::exception_ptr exception;
    std::optional<flow_value_t> terminal_flow;
};

struct instance_spot_activation_materializer_t
{
    std::function<task_t<bool> (const protocol::instance_spot_activation_header_t &,
                                const authority_snapshot_t &,
                                std::function<task_t<void> (bool)> &)>
      prepare;
    std::function<task_t<instance_spot_activation_result_t> (
      std::shared_ptr<const protocol::instance_activation_message_t>,
      std::function<task_t<zlink::message_t> (std::function<void ()> &)>,
      std::function<void ()>)>
      dispatch;
    std::function<task_t<result_t<protocol::instance_spot_activation_header_t>> (
      protocol::instance_spot_activation_header_t)>
      select_target;
    std::function<std::optional<::zlink::framework::detail::factory_relocation_kind_t> (
      const std::string &)>
      relocation_policy;
    std::function<bool (const protocol::instance_spot_activation_header_t &,
                        const authority_snapshot_t &)>
      matches_local;

    std::vector<std::string> metric_types;
    // Deletes a reservation that this node made and does not use any more.
    std::function<task_t<void> (discarded_reservation_t)> cleanup_reservation;

    explicit operator bool () const noexcept
    {
        return static_cast<bool> (prepare) && static_cast<bool> (dispatch);
    }
};

using instance_spot_activation_completion_t =
  std::function<void (foundation::operation_terminal_t,
                      protocol::reply_header_t,
                      std::optional<protocol::application_payload_t>)>;

enum class actor_transfer_role_t
{
    source,
    target
};

struct actor_transfer_prepare_t
{
    actor_transfer_role_t role = actor_transfer_role_t::source;
    std::string transfer_id;
    actor_ref_t actor;
    std::string source_spot_id;
    std::string target_spot_id;
    std::uint64_t target_spot_generation = 0;
    zlink::routing_id_t target_node_rid = zlink::routing_id_t::from (std::uint32_t{0});
};

struct actor_transfer_prepare_result_t
{
    actor_ref_t current_actor;
    std::uint64_t membership_epoch = 0;
};

class actor_transfer_token_t
{
  public:
    actor_transfer_token_t () = default;
    task_t<bool> commit (std::uint64_t membership_epoch);
    task_t<bool> activate ();

  private:
    task_t<bool> commit_membership ();
    friend class public_host_runtime_t;
    std::weak_ptr<public_host_runtime_t> _host;
    stateful::membership_token_t _membership;
    actor_transfer_role_t _role = actor_transfer_role_t::source;
    std::uint64_t _membership_epoch = 0;
    bool _terminal = false;
};

class spot_handle_t
{
  public:
    spot_handle_t () = default;
    spot_handle_t (std::shared_ptr<public_host_runtime_t> host, stateful::object_ref_t object);

    spot_status_t status () const;
    const std::string &spot_id () const noexcept;
    task_t<zlink::submit_result_t>
    send_to_spot (const zlink::routing_id_t &target_node_rid,
                  const std::string &target_spot_id,
                  detail::spot_route_version_t target_version,
                  const std::vector<zlink::message_t> &parts,
                  zlink::send_flags_t flags = zlink::send_flags_t::none,
                  std::span<const std::uint8_t> metadata = {});
    task_t<zlink::submit_result_t> request_to_spot (const zlink::routing_id_t &target_node_rid,
                                                    const std::string &target_spot_id,
                                                    detail::spot_route_version_t target_version,
                                                    const std::vector<zlink::message_t> &parts,
                                                    pending_operation_t &operation,
                                                    zlink::send_flags_t flags,
                                                    std::chrono::milliseconds timeout,
                                                    std::span<const std::uint8_t> metadata = {},
                                                    spot_request_completion_t completion = {});
    task_t<void> publish (std::string channel_name,
                          std::string topic,
                          std::vector<zlink::message_t> parts,
                          std::map<std::string, std::string> metadata = {},
                          std::function<void (const zlink::routing_id_t &, zlink::submit_result_t)>
                            failure_observer = {});
    void set_subscription (const std::string &channel_name, const std::string &topic);
    void unset_subscription (const std::string &channel_name, const std::string &topic);
    bool close () noexcept;

  private:
    std::shared_ptr<public_host_runtime_t> _host;
    stateful::object_ref_t _object;
};

class actor_handle_t
{
  public:
    actor_handle_t () = default;
    actor_handle_t (std::shared_ptr<public_host_runtime_t> host,
                    actor_ref_t actor,
                    stateful::object_ref_t object);

    const actor_ref_t &ref () const noexcept;
    task_t<zlink::submit_result_t> join_entry_spot (const zlink::routing_id_t &target_node_rid,
                                                    const std::vector<zlink::message_t> &parts,
                                                    pending_operation_t &operation,
                                                    std::chrono::steady_clock::time_point deadline,
                                                    std::string content_type = {});
    task_t<zlink::submit_result_t> join_spot (const zlink::routing_id_t &target_node_rid,
                                              const std::string &target_spot_id,
                                              std::uint64_t target_spot_generation,
                                              const std::vector<zlink::message_t> &parts,
                                              pending_operation_t &operation,
                                              std::chrono::steady_clock::time_point deadline,
                                              std::string content_type = {});
    task_t<zlink::submit_result_t> send_to (const actor_ref_t &target,
                                            const std::vector<zlink::message_t> &parts,
                                            zlink::send_flags_t flags = zlink::send_flags_t::none,
                                            std::span<const std::uint8_t> metadata = {});
    task_t<zlink::submit_result_t> request_to (const actor_ref_t &target,
                                               const std::vector<zlink::message_t> &parts,
                                               pending_operation_t &operation,
                                               zlink::send_flags_t flags,
                                               std::chrono::milliseconds timeout,
                                               std::span<const std::uint8_t> metadata = {});

  private:
    std::shared_ptr<public_host_runtime_t> _host;
    actor_ref_t _actor;
    stateful::object_ref_t _object;
};

class public_host_runtime_t : public std::enable_shared_from_this<public_host_runtime_t>
{
  public:
    explicit public_host_runtime_t (host_options_t options);
    ~public_host_runtime_t ();

    public_host_runtime_t (const public_host_runtime_t &) = delete;
    public_host_runtime_t &operator= (const public_host_runtime_t &) = delete;

    void start ();
    void disable_shutdown_linger () noexcept;
    void close (std::optional<std::chrono::steady_clock::time_point> shutdown_deadline =
                  std::nullopt) noexcept;

    /* Flow-capture provider (flow-correlation §4): gates whether the host's
     * internal decode paths validate/materialize wire flow fields as flow
     * values. Unset keeps capture on (callers without diagnostics wiring).
     * Set once before start(); reads race-free afterwards. */
    void set_flow_capture_provider (std::function<bool ()> provider) noexcept
    {
        _flow_capture = std::move (provider);
    }

    bool capture_flow () const { return !_flow_capture || _flow_capture (); }
    void set_delay_owner (detail::delay_owner_t &owner) noexcept { _delay_owner = &owner; }

    void configure_peer_reconcile (std::function<void (const std::vector<std::uint8_t> &)> request);
    bool connect_peer (const std::string &endpoint,
                       std::optional<zlink::routing_id_t> expected = std::nullopt,
                       std::uint64_t expected_lifecycle_generation = 0,
                       std::string security_identity = "default",
                       bool automatic = false);
    void expect_peer (const std::string &endpoint,
                      const zlink::routing_id_t &expected,
                      std::uint64_t expected_lifecycle_generation,
                      std::string security_identity);
    void forget_peer (const std::string &endpoint, const zlink::routing_id_t &expected);
    task_t<void> expect_peer_async (std::string endpoint,
                                    zlink::routing_id_t expected,
                                    std::uint64_t expected_lifecycle_generation,
                                    std::string security_identity);
    task_t<void> forget_peer_async (std::string endpoint, zlink::routing_id_t expected);
    void disconnect_peer (const std::string &endpoint) noexcept;
    bool disconnect_peer (const std::vector<std::uint8_t> &expected_routing_id,
                          const std::string &endpoint) noexcept;
    node_status_t status () const;
    std::size_t pending_operation_count () const noexcept;
    std::size_t pending_drain_operation_count () const noexcept;
    task_t<void> seal_relocation_targets (
      std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt);
    task_t<bool> await_previous_relocation_target (protocol::relocation_id_t relocation,
                                                   std::uint64_t attempt_generation,
                                                   const stateful::object_ref_t &object,
                                                   std::chrono::steady_clock::time_point deadline);
    task_t<bool> has_finishing_relocation_target ();
    task_t<void>
    await_finishing_relocation_targets (std::chrono::steady_clock::time_point deadline_at);
    void fail_pending_actor_ingress (const actor_ref_t &actor);
    bool has_pending_relocation_requests (const actor_ref_t &actor);
    void set_channel_weight (const std::string &channel_name, std::uint32_t weight);
    task_t<void> register_actor_request (pending_operation_t &operation,
                                         std::chrono::milliseconds timeout);
    mesh::raw_mesh_node_owner_t &transport () noexcept;
    task_t<bool> send_message_follow (const std::vector<std::uint8_t> &target_routing_id,
                                      const protocol::message_follow_notice_t &notice);
    stateful::stateful_object_runtime_t &objects () noexcept;
    void configure_location_execution (
      std::function<std::chrono::steady_clock::time_point ()> clock,
      std::function<task_t<runtime::serial_execution_queue_t::ready_confirmation_t> (
        stateful::object_ref_t)> observer,
      std::function<object_creation_t ()> begin_creation = {});
    std::stop_token relocation_stop_token () const noexcept;
    task_t<std::function<task_t<void> (std::optional<authority_snapshot_t>)>>
    prepare_store_ready (stateful::object_ref_t object);
    task_t<stateful::stateful_error_t>
    destroy_application_actor_async (std::string actor_id,
                                     std::uint64_t object_generation,
                                     std::optional<std::uint64_t> owner = std::nullopt);
    task_t<stateful::stateful_error_t>
    discard_application_actor_async (std::string actor_id,
                                     std::uint64_t object_generation,
                                     std::optional<std::uint64_t> owner = std::nullopt);
    task_t<stateful::stateful_error_t>
    finish_closing_actor_async (std::string actor_id,
                                std::uint64_t object_generation,
                                std::optional<std::uint64_t> owner = std::nullopt);
    stateful::stream_session_registry_t &sessions () noexcept;
    void
    configure_maintenance (stateful::maintenance_provider_set_t providers,
                           stateful::relocation_limits_t limits = {},
                           stateful::maintenance_runtime_t::observer_t relocation_observer = {});
    void configure_relocation (
      std::shared_ptr<stateful::authority_relocation_port_t> authority,
      std::shared_ptr<stateful::aggregate_authority_port_t> aggregate_authority = {},
      stateful::relocation_limits_t limits = {},
      stateful::maintenance_runtime_t::observer_t relocation_observer = {});
    task_t<void> await_relocation_publication (const authority_snapshot_t &authority,
                                               std::chrono::steady_clock::time_point deadline);
    stateful::maintenance_runtime_t *maintenance () noexcept;
    stateful::host_maintenance_runtime_t *termination () noexcept;
    /* Target-side relocation instruments, wired by the host service that
     * owns the metrics surface. All hooks are optional. */
    struct relocation_target_metrics_t
    {
        std::function<void ()> cutover_timeout;
        std::function<void (double)> target_resume_seconds;
    };
    void configure_relocation_target_metrics (relocation_target_metrics_t metrics);
    /* Source-local relocation instrument (25 §"zlink.relocation.
     * route_convergence"). Optional; forwards to the maintenance runtime,
     * which must already be configured (configure_relocation /
     * configure_maintenance). */
    void
    configure_relocation_source_metrics (std::function<void (double)> route_convergence_metric);
    stateful::raw_relocation_replay_coordinator_t &relocation_wire () noexcept;
    void
    configure_user_spot_operations (std::shared_ptr<zlink::framework::location_repository_t> store,
                                    user_spot_materializer_t materializer,
                                    user_spot_closer_t closer = {});
    // Shared target-owned creation hooks for User Spot cmd 47 (Location Runtime §7, §7.1).
    void configure_target_reservation_hooks (
      std::shared_ptr<unconfirmed_reservation_tracker_t> tracker,
      std::function<bool ()> owns_live,
      std::function<std::function<void ()> (std::function<void ()>)> on_owner_lease_ended,
      std::function<task_t<void> (discarded_reservation_t)> cleanup_reservation,
      std::function<std::optional<location_owner_token_t> ()> reply_owner = {});
    void configure_spot_route_fence_resolver (spot_route_fence_resolver_t resolver);
    using actor_left_target_t = std::function<task_t<void> (
      protocol::actor_left_command_t, std::vector<std::uint8_t>, std::uint64_t)>;
    void configure_actor_left (actor_left_target_t target);

    using actor_destroy_target_t = std::function<task_t<bool> (protocol::actor_route_fence_t)>;
    void configure_actor_destroy (actor_destroy_target_t target);
    void configure_actor_create_operations (actor_create_operation_target_t target);
    void configure_actor_join_operations (actor_join_operation_target_t target);
    void cancel_actor_join_relocation (std::string handoff_id);
    // A readiness source is supplied only to the fresh attempt that may take Join preparation.
    using actor_join_relocation_prepare_validator_t =
      std::function<task_t<std::optional<result_t<void>>> (
        const protocol::relocation_prepare_t &,
        std::chrono::steady_clock::time_point,
        std::chrono::steady_clock::time_point,
        std::shared_ptr<task_completion_source_t<void>>)>;
    using actor_join_recovery_consumer_t =
      std::function<task_t<bool> (stateful::frozen_object_state_t &,
                                  const stateful::object_ref_t &,
                                  const protocol::relocation_prepare_t &,
                                  std::chrono::steady_clock::time_point,
                                  std::stop_token)>;
    /* Cleanup symmetry for the consumer above (15 §4.2: each Actor is
     * admitted independently). Any staging failure after the consumer took
     * the ZLJR record must give the entry back, or every later attempt for
     * that Actor on this node is refused by the leftover. */
    using actor_join_recovery_rollback_t = std::function<task_t<void> (
      const std::string &, const stateful::object_ref_t &, const std::string &)>;
    using actor_relocation_authority_resolver_t =
      std::function<std::optional<stateful::actor_relocation_spot_t> (
        const stateful::object_ref_t &, const protocol::relocation_prepare_t &)>;
    using actor_join_committed_authority_adopter_t =
      std::function<bool (const stateful::object_ref_t &, std::uint64_t, std::uint64_t)>;
    void configure_actor_join_relocation (
      actor_join_relocation_prepare_validator_t prepare_validator,
      actor_join_recovery_consumer_t recovery_consumer,
      actor_relocation_authority_resolver_t authority_spot_resolver,
      actor_join_recovery_rollback_t recovery_rollback,
      actor_join_committed_authority_adopter_t authority_adopter,
      std::function<task_t<void> ()> discard_unclaimed_admissions = {});
    void configure_instance_spot_operations (
      std::shared_ptr<zlink::framework::location_repository_t> store,
      std::function<std::optional<location_owner_token_t> ()> owner,
      instance_spot_activation_materializer_t materializer);
    // Step 1 of a Close that the local User Spot owner requests itself.
    task_t<spot_close_commit_t>
    begin_local_user_spot_close (const std::string &spot_id,
                                 std::uint64_t object_generation,
                                 std::uint64_t authority_owner_generation);
    task_t<spot_close_commit_t>
    begin_instance_spot_close (const std::string &stable_type,
                               const std::string &spot_id,
                               std::uint64_t object_generation,
                               std::uint64_t authority_owner_generation);
    bool evict_instance_spot (const std::string &stable_type,
                              const std::string &spot_id,
                              std::uint64_t object_generation,
                              std::uint64_t authority_owner_generation,
                              std::function<void ()> close_local);
    void configure_session_route_owner (
      std::function<std::optional<location_owner_token_t> ()> owner_resolver);
    void configure_stateful_dispatch (stateful::accepted_record_authority_resolver_t resolver,
                                      live_location_reader_t *sources = nullptr);
    void configure_stateful_dispatch (
      std::function<std::shared_ptr<const location_owner_token_t> ()> owner,
      live_location_reader_t *sources = nullptr);
    task_t<std::optional<stateful::accepted_record_authority_t>>
    accepted_record_authority (stateful::accepted_record_authority_query_t query,
                               std::shared_ptr<const location_owner_token_t> owner,
                               live_location_reader_t *sources = nullptr) const;
    void forward_relocation_application (const stateful::object_ref_t &owner,
                                         const stateful::turn_record_t &record,
                                         const std::vector<std::uint8_t> &target_routing_id,
                                         std::uint64_t target_generation,
                                         std::uint64_t target_lease_generation,
                                         std::chrono::milliseconds window,
                                         std::optional<std::uint64_t> target_authority_generation);
    void configure_message_follow_handler (
      std::function<void (const protocol::message_follow_notice_t &)> handler);
    void configure_bound_session_operations (bound_session_operations_t operations);
    void configure_late_session_route_update (
      std::function<void (const protocol::session_relocation_route_t &)> reporter);
    task_t<bool> seal_session_remote (
      zlink::routing_id_t session_owner_node,
      protocol::session_relocation_seal_t seal,
      std::chrono::milliseconds timeout,
      std::chrono::steady_clock::time_point operation_deadline,
      session_relocation_seal_completion_t completion,
      foundation::operation_scope_t scope = foundation::operation_scope_t::request);
    task_t<bool>
    activate_instance_spot_remote (const zlink::routing_id_t &target_node,
                                   protocol::instance_spot_activation_header_t request,
                                   std::optional<std::map<std::string, std::string>> metadata,
                                   protocol::application_payload_t application_payload,
                                   std::chrono::milliseconds timeout,
                                   instance_spot_activation_completion_t completion);
    task_t<bool> send_instance_spot_activation_remote (
      const zlink::routing_id_t &target_node,
      protocol::instance_spot_activation_header_t request,
      std::optional<std::map<std::string, std::string>> metadata,
      protocol::application_payload_t application_payload);
    // failure_kind, when non-null, is set only for an exact-identity-fenced
    // explicit relocationFailed(53) reply (mapped from its wire failure_code
    // via the framework's typed classification) — left untouched for a
    // timeout, transport failure, or malformed/mismatched reply, so a
    // caller that wants to distinguish "target explicitly rejected this"
    // from "no usable reply arrived" can.
    task_t<stateful::relocation_prepare_result_t> prepare_relocation_remote (
      const zlink::routing_id_t &target_node,
      protocol::relocation_prepare_t prepare,
      std::chrono::milliseconds timeout,
      foundation::operation_scope_t scope = foundation::operation_scope_t::request);
    task_t<bool> cutover_relocation_remote (const zlink::routing_id_t &target_node,
                                            protocol::relocation_cutover_t cutover);
    task_t<bool> route_session_remote (const zlink::routing_id_t &session_owner_node,
                                       protocol::session_relocation_route_t route);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    std::function<task_t<bool> (const protocol::session_relocation_route_t &)>
      session_route_submit_probe;
    std::size_t pending_relocation_ready_reply_count () const
    {
        std::lock_guard lock (_relocation_ready_reply_mutex);
        return _relocation_ready_replies.size ();
    }
    void observe_relocation_ready_for_test (std::shared_ptr<task_completion_source_t<void>> ready,
                                            mesh::service_mailbox_record_t request,
                                            protocol::relocation_prepare_t prepare)
    {
        observe_relocation_ready (std::move (ready), std::move (request), std::move (prepare));
    }
#endif
    void submit_session_route_commit (const protocol::session_relocation_route_t &route,
                                      std::function<void (bool)> settled = {});
    task_t<void> clear_session_journal_terminal (protocol::relocation_id_t relocation,
                                                 std::string actor_id);
    // Host start: releases what ended hosts left Creating and finishes this host's Closing.
    task_t<std::size_t> release_ended_instance_spots ();
    task_t<bool> create_user_spot_remote (const zlink::routing_id_t &target_node,
                                          protocol::user_spot_create_header_t request,
                                          std::vector<std::uint8_t> creation_payload,
                                          std::chrono::milliseconds timeout,
                                          user_spot_create_completion_t completion);
    task_t<bool> create_actor_remote (zlink::routing_id_t target_node,
                                      protocol::actor_create_header_t request,
                                      std::vector<std::uint8_t> creation_payload,
                                      std::chrono::milliseconds timeout,
                                      actor_create_operation_completion_t completion);
    task_t<bool> close_user_spot_remote (const zlink::routing_id_t &target_node,
                                         protocol::user_spot_close_header_t request,
                                         std::chrono::steady_clock::time_point deadline,
                                         user_spot_close_completion_t completion);

    spot_handle_t entry_spot ();
    spot_handle_t get_or_create_spot (std::string spot_id);
    task_t<spot_handle_t> get_or_create_spot_async (std::string spot_id);
    task_t<spot_handle_t> get_or_create_spot_async (std::string spot_id,
                                                    std::optional<stateful::object_ref_t> reserved,
                                                    std::string stable_type);
    task_t<zlink::submit_result_t>
    send_to_spot_from (std::string source_spot_id,
                       const zlink::routing_id_t &target_node_rid,
                       const std::string &target_spot_id,
                       detail::spot_route_version_t target_version,
                       const std::vector<zlink::message_t> &parts,
                       zlink::send_flags_t flags = zlink::send_flags_t::none,
                       std::span<const std::uint8_t> metadata = {});
    task_t<zlink::submit_result_t>
    request_to_spot_from (std::string source_spot_id,
                          const zlink::routing_id_t &target_node_rid,
                          const std::string &target_spot_id,
                          detail::spot_route_version_t target_version,
                          const std::vector<zlink::message_t> &parts,
                          pending_operation_t &operation,
                          zlink::send_flags_t flags,
                          std::chrono::milliseconds timeout,
                          std::span<const std::uint8_t> metadata = {},
                          spot_request_completion_t completion = {});
    actor_handle_t create_actor (std::string actor_type, std::string actor_id);
    task_t<actor_handle_t> create_reserved_actor_async (std::string actor_type,
                                                        stateful::object_ref_t reserved);
    task_t<zlink::submit_result_t> send_to_actor (
      const actor_ref_t &target,
      const std::vector<zlink::message_t> &parts,
      std::span<const std::uint8_t> metadata = {},
      std::uint64_t authority_owner_generation = 0,
      std::uint64_t owner_lease_generation = 0,
      std::optional<protocol::actor_message_header_t::bound_session_source_t> bound_session_source =
        std::nullopt,
      std::uint64_t node_generation = 0);
    task_t<zlink::submit_result_t>
    send_bound_session (const actor_ref_t &actor,
                        const zlink::routing_id_t &session_owner,
                        std::uint64_t expected_binding_generation,
                        std::uint64_t authority_owner_generation,
                        std::uint64_t owner_lease_generation,
                        protocol::application_payload_t application,
                        zlink::framework::detail::backend::raw_send_stage_trace_t trace = {},
                        std::optional<std::uint8_t> channel = std::nullopt);
    task_t<zlink::submit_result_t> request_to_actor (
      const actor_ref_t &target,
      const std::vector<zlink::message_t> &parts,
      pending_operation_t &operation,
      std::chrono::milliseconds timeout,
      std::span<const std::uint8_t> metadata = {},
      std::uint64_t authority_owner_generation = 0,
      std::uint64_t owner_lease_generation = 0,
      std::optional<protocol::actor_message_header_t::bound_session_source_t> bound_session_source =
        std::nullopt,
      std::uint64_t node_generation = 0,
      foundation::operation_scope_t scope = foundation::operation_scope_t::request,
      std::shared_ptr<detail::stream_reply_submission_t> stream_reply_submission = {},
      bool omit_wire_deadline = false);
    task_t<zlink::submit_result_t> send_to_node (const zlink::routing_id_t &target,
                                                 const std::vector<zlink::message_t> &parts);
    task_t<zlink::submit_result_t> send_to_node (const zlink::routing_id_t &target,
                                                 std::vector<zlink::message_t> &&parts);
    task_t<zlink::submit_result_t>
    request_to_node (const zlink::routing_id_t &target,
                     std::vector<zlink::message_t> parts,
                     std::chrono::milliseconds timeout,
                     foundation::operation_registry_t::callback_t &&completion,
                     std::shared_ptr<task_completion_source_t<void>> admitted = {});
    result_t<receive_record_t>
    decode_operation_record (call_id_t operation,
                             operation_kind_t kind,
                             foundation::operation_terminal_t terminal,
                             const protocol::reply_header_t *reply) const;
    task_t<zlink::submit_result_t> request_to_node (const zlink::routing_id_t &target,
                                                    std::vector<zlink::message_t> parts,
                                                    pending_operation_t &operation,
                                                    std::chrono::milliseconds timeout);
    task_t<zlink::submit_result_t> send_to_channel (const std::string &channel_name,
                                                    const std::vector<zlink::message_t> &parts);
    task_t<zlink::submit_result_t> request_to_channel (const std::string &channel_name,
                                                       const std::vector<zlink::message_t> &parts,
                                                       pending_operation_t &operation,
                                                       std::chrono::milliseconds timeout);
    // The coroutine owns both callbacks; a caller may discard the task.
    task_t<std::size_t> dispatch_ready (mesh::service_mailbox_t::application_dispatch_t dispatch,
                                        bool accept_application_receive = true,
                                        std::function<bool ()> next_application_receive = {},
                                        std::optional<zlink::poll_event_flag_t> readiness = {});
    task_t<std::size_t>
    dispatch_hosted_ready (mesh::service_mailbox_t::application_dispatch_t dispatch,
                           bool accept_application_receive = true,
                           std::function<bool ()> next_application_receive = {},
                           std::optional<zlink::poll_event_flag_t> readiness = {});
    task_t<std::size_t>
    dispatch_ready_impl (mesh::service_mailbox_t::application_dispatch_t dispatch,
                         bool accept_application_receive,
                         std::function<bool ()> next_application_receive,
                         std::optional<zlink::poll_event_flag_t> waited,
                         bool standalone);
    std::optional<zlink::poll_event_flag_t> wait_for_dispatch_activity_impl (
      std::chrono::milliseconds timeout,
      bool accept_application_receive,
      std::optional<std::chrono::steady_clock::time_point> next_activity,
      bool standalone) noexcept;
    using application_owner_result_t = std::variant<bool, task_t<bool>>;
    application_owner_result_t
    dispatch_application_owner (std::string owner,
                                const mesh::service_mailbox_t::application_dispatch_t dispatch,
                                std::function<void ()> started,
                                std::function<void ()> rejected);
    std::optional<zlink::poll_event_flag_t> wait_for_dispatch_activity (
      std::chrono::milliseconds timeout,
      bool accept_application_receive,
      std::optional<std::chrono::steady_clock::time_point> next_activity) noexcept;
    std::optional<zlink::poll_event_flag_t> wait_for_hosted_dispatch_activity (
      std::chrono::milliseconds timeout,
      bool accept_application_receive,
      std::optional<std::chrono::steady_clock::time_point> next_activity) noexcept;
    task_t<std::pair<bool, std::optional<std::chrono::steady_clock::time_point>>>
    next_dispatch_activity_async ();
    void signal_dispatch_activity () noexcept;
    task_t<bool> prepare_actor_transfer_async (const actor_transfer_prepare_t &prepare,
                                               actor_transfer_token_t &token,
                                               actor_transfer_prepare_result_t &result);
    bool reply (const reply_token_t &token, const std::vector<zlink::message_t> &parts);
    bool reply (const reply_token_t &token, std::vector<zlink::message_t> &&parts);

    static actor_ref_t remote_actor_ref (const zlink::routing_id_t &node,
                                         std::string actor_id,
                                         std::uint64_t generation,
                                         std::string mesh_name = {})
    {
        return ::zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (node.to_string ()), {}, std::move (actor_id), generation,
          std::move (mesh_name));
    }

    task_t<std::optional<stateful::object_ref_t>>
    resolve_actor_async (const actor_ref_t &actor) const;
    task_t<std::optional<stateful::object_ref_t>> resolve_spot_async (std::string spot_id) const;
    // Relocation flow §4.2: the execution queue that owns a participant's application turns,
    // where its source seal cut runs; without it the cut runs at the mailbox alone.
    using relocation_gate_t =
      std::function<task_t<std::shared_ptr<runtime::serial_execution_queue_t>> (
        const stateful::object_ref_t &)>;
    using native_spot_target_t =
      std::function<task_t<std::shared_ptr<runtime::serial_application_target_t>> (
        std::string, std::optional<protocol::spot_route_fence_t>)>;
    void configure_relocation_gate (relocation_gate_t gate,
                                    native_spot_target_t target = {},
                                    mesh::service_mailbox_t::application_dispatch_t resume = {});

  private:
    task_t<stateful::stateful_error_t>
    remove_application_actor_async (std::string actor_id,
                                    std::uint64_t object_generation,
                                    stateful::stateful_object_runtime_t::destroy_mode_t mode,
                                    std::optional<std::uint64_t> owner = std::nullopt);
    std::shared_ptr<void> reserve_owned_infrastructure_task ();
    void observe_owned_infrastructure_task (task_t<void> task);
    void release_owned_infrastructure_task () noexcept;
    void drain_owned_infrastructure_tasks (
      std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt) noexcept;
    task_t<void> complete_session_relocation_seal (
      protocol::session_relocation_seal_t seal,
      location_owner_token_t owner,
      std::vector<std::uint8_t> response_routing_id,
      std::function<void (const std::vector<std::uint8_t> &)> reconcile,
      std::shared_ptr<void> reservation);
    task_t<void> complete_bound_session_close (mesh::service_mailbox_record_t record,
                                               task_t<void> close,
                                               std::shared_ptr<void> reservation);
    template <typename Parts> bool reply_parts (const reply_token_t &token, Parts &&parts);
    mesh::service_node_descriptor_t
    expected_peer_descriptor (const std::string &endpoint,
                              const zlink::routing_id_t &expected,
                              std::uint64_t expected_lifecycle_generation,
                              std::string security_identity) const;

    // Relocation flow §4.2 cut S of a source seal (stateful_object_runtime_t
    // relocation_source_cut_t), run in the first participant's execution queue.
    task_t<std::optional<std::vector<std::vector<stateful::turn_record_t>>>>
    cut_relocation_source (std::vector<stateful::object_ref_t> participants,
                           std::shared_ptr<stateful::relocation_seal_binding_t> binding);
    task_t<std::optional<stateful::object_ref_t>> resolve_actor_async (std::string actor_id) const;
    void attach_relocation_terminals (stateful::maintenance_runtime_t &maintenance);

    struct instance_activation_ready_t
    {
        authority_snapshot_t snapshot;
    };
    using instance_activation_admission_t =
      std::variant<instance_activation_ready_t, instance_spot_activation_result_t>;
    struct instance_activation_operation_t
    {
        task_completion_source_t<instance_activation_admission_t> admission;
        task_completion_source_t<void> ordered;
        task_completion_source_t<void> terminal;
        // The FIFO tail identifies the activation open to new arrivals (§4.2).
        std::weak_ptr<instance_activation_operation_t> creator;
        // Operations in one activation share identities until each admission settles.
        std::string received_key;
        std::shared_ptr<
          std::unordered_map<std::string, std::weak_ptr<instance_activation_operation_t>>>
          received;
    };
    task_t<void> dispatch_instance_spot_activation (
      protocol::instance_activation_message_t command,
      std::shared_ptr<const mesh::service_mailbox_reply_target_t> reply_record,
      std::function<void (instance_spot_activation_result_t)> done = {},
      std::optional<mesh::service_mailbox_record_t> input = {},
      bool replaced = false);
    task_t<void> dispatch_instance_spot_activation_core (
      std::shared_ptr<protocol::instance_activation_message_t> command,
      std::shared_ptr<const mesh::service_mailbox_reply_target_t> reply_record,
      std::function<void (instance_spot_activation_result_t)> done,
      std::shared_ptr<instance_activation_operation_t> operation,
      std::shared_ptr<instance_activation_operation_t> creator,
      std::shared_ptr<instance_activation_operation_t> predecessor,
      std::optional<mesh::service_mailbox_record_t> input,
      std::optional<std::chrono::steady_clock::time_point> request_deadline,
      std::string operation_key,
      std::function<void ()> arm_activation_deadline = {},
      std::shared_ptr<std::atomic_bool> deadline_settled = {});
    friend class spot_handle_t;
    friend class actor_handle_t;
    friend class actor_transfer_token_t;
    friend struct public_host_runtime_test_access_t;
    task_t<void> publish_reserved_actor_async (
      std::string actor_type,
      stateful::object_ref_t reserved,
      std::optional<std::pair<std::string, stateful::object_ref_t>> previous,
      bool factory_owner);
    friend class ::zlink::framework::detail::spot_node_runtime_t;

    task_t<spot_close_commit_t> begin_user_spot_close (protocol::user_spot_close_fence_t target);

    spot_handle_t bind_relocation_spot (stateful::object_ref_t object);
    task_t<stateful::stateful_error_t>
    advance_local_actor_authority (stateful::object_ref_t committed,
                                   std::optional<authority_snapshot_t> ready = std::nullopt);

    protocol::application_payload_t
    encode_application (const std::vector<zlink::message_t> &parts,
                        std::span<const std::uint8_t> metadata = {}) const;
    protocol::application_payload_t
    encode_application (std::vector<zlink::message_t> &&parts,
                        std::span<const std::uint8_t> metadata = {}) const;
    actor_ref_t framework_actor_ref (const stateful::object_ref_t &object,
                                     std::string actor_type) const;
    call_id_t next_operation ();
    task_t<std::optional<mesh::raw_mesh_node_owner_t::local_operation_reservation_t>>
    prepare_local_completion (pending_operation_t &operation);
    std::chrono::steady_clock::time_point register_local_completion (
      pending_operation_t &operation,
      const mesh::raw_mesh_node_owner_t::local_operation_reservation_t &reservation,
      std::chrono::steady_clock::time_point deadline,
      spot_request_completion_t completion = {},
      std::function<task_t<void> ()> incomplete = {},
      mesh_request_surface_t request_surface = mesh_request_surface_t::none);
    bool enqueue_completion (const pending_operation_t &operation,
                             receive_record_t record,
                             std::vector<zlink::message_t> parts);
    task_t<zlink::submit_result_t>
    begin_local_actor_join (const actor_ref_t &actor,
                            const std::string &target_spot_id,
                            std::uint64_t target_spot_generation,
                            const std::vector<zlink::message_t> &parts,
                            pending_operation_t &operation,
                            std::chrono::steady_clock::time_point deadline,
                            std::string content_type = {});
    bool complete_local_actor_join (pending_operation_t operation,
                                    std::string actor_type,
                                    stateful::membership_token_t membership,
                                    const result_t<actor_join_operation_result_t> &result,
                                    const std::vector<zlink::message_t> &parts);
    task_t<zlink::submit_result_t> enqueue_local_actor_message (
      const actor_ref_t &target,
      record_kind_t kind,
      const std::vector<zlink::message_t> &parts,
      pending_operation_t *operation = nullptr,
      std::optional<protocol::actor_message_header_t::bound_session_source_t> bound_session_source =
        std::nullopt,
      std::chrono::milliseconds timeout = {},
      std::uint64_t authority_owner_generation = 0,
      std::uint64_t owner_lease_generation = 0,
      std::shared_ptr<detail::stream_reply_submission_t> stream_reply_submission = {},
      bool omit_wire_deadline = false);
    task_t<zlink::submit_result_t>
    enqueue_local_spot_send (protocol::spot_route_fence_t target,
                             const std::vector<zlink::message_t> &parts,
                             std::string source_spot_id = {});
    task_t<zlink::submit_result_t>
    enqueue_local_spot_request (const protocol::spot_route_fence_t &target,
                                const std::vector<zlink::message_t> &parts,
                                pending_operation_t &operation,
                                std::chrono::milliseconds timeout,
                                std::span<const std::uint8_t> metadata,
                                spot_request_completion_t completion = {},
                                std::string source_spot_id = {});
    task_t<std::optional<route_fence_t>>
    resolve_spot_route_fence (zlink::routing_id_t target_node_rid,
                              std::string target_spot_id,
                              detail::spot_route_version_t target_version);
    bool complete_local_request (const pending_operation_t &operation,
                                 const std::vector<zlink::message_t> &parts);
    result_t<operation_completion_t>
    decode_operation_completion (const pending_operation_t &operation,
                                 operation_kind_t kind,
                                 foundation::operation_terminal_t terminal,
                                 foundation::completion_payload_t payload);
    task_t<std::pair<std::size_t, receive_batch_budget_t>> dispatch_user_spot_batch (
      std::shared_ptr<location_repository_t> store,
      user_spot_materializer_t materializer,
      user_spot_closer_t user_spot_closer,
      actor_destroy_target_t actor_destroy_target,
      actor_create_operation_target_t actor_create_target,
      actor_join_operation_target_t actor_join_target,
      std::function<std::optional<location_owner_token_t> ()> session_route_owner_resolver,
      std::function<void (const protocol::message_follow_notice_t &)> message_follow_handler,
      bound_session_operations_t bound_session_operations,
      std::function<void (const protocol::session_relocation_route_t &)>
        late_session_route_update_reporter,
      receive_batch_budget_t infrastructure_budget,
      std::size_t count,
      std::shared_ptr<mesh::service_mailbox_claim_t> claim);
    task_t<std::size_t> dispatch_user_spot_operations ();
    task_t<std::size_t>
    dispatch_user_spot_operations (std::shared_ptr<mesh::service_mailbox_claim_t> &&first_claim,
                                   receive_batch_budget_t infrastructure_budget);
    using application_claim_result_t = std::variant<std::size_t, task_t<std::size_t>>;
    task_t<std::size_t>
    dispatch_application_claim (std::shared_ptr<mesh::service_mailbox_claim_t> claim,
                                mesh::service_mailbox_t::application_dispatch_t dispatch,
                                std::shared_ptr<application_claim_batch_t> batch = {});
    application_claim_result_t
    dispatch_application_claim (const std::shared_ptr<application_claim_batch_t> &batch);
    task_t<std::size_t>
    continue_application_claim (std::shared_ptr<application_claim_batch_t> batch,
                                std::exception_ptr failure);
    void
    fail_application_claim (const std::shared_ptr<application_claim_batch_t> &batch,
                            std::exception_ptr error,
                            mesh::service_mailbox_settlement_t release_mailbox_reservation = {},
                            std::optional<std::size_t> failed_index = {});
    task_t<void>
    admit_spot_application (const stateful::object_ref_t &object,
                            const std::shared_ptr<runtime::serial_execution_queue_t> &gate,
                            const mesh::service_mailbox_t::application_dispatch_t &dispatch,
                            std::function<void ()> publish);
    task_t<stateful::stateful_error_t> dispatch_ready_instance_spot (
      const protocol::instance_activation_message_t &command,
      mesh::service_mailbox_record_t original,
      std::shared_ptr<const mesh::service_mailbox_reply_target_t> reply_target,
      std::function<bool ()> claim_admission = {});
    task_t<bool>
    // The awaiting record continuation owns the owner, query and callback.
    dispatch_native_spot (const stateful::object_ref_t &object,
                          mesh::service_mailbox_t::claim_handle_t slot,
                          stateful::claimed_ingress_t &&query,
                          std::shared_ptr<const local_application_dispatch_t> application,
                          std::optional<stateful::retained_relocation_source_t> retained,
                          const mesh::service_mailbox_t::application_dispatch_t &dispatch);
    task_t<bool> notify_stateful_owner (const stateful::object_ref_t &owner);
    bool claim_stateful_owner (const stateful::object_ref_t &object,
                               const mesh::service_mailbox_t::application_dispatch_t &dispatch);
    task_t<bool>
    // A restoring seal is passed by the gate admission that observed it.
    dispatch_stateful_owner (const stateful::object_ref_t &object,
                             const mesh::service_mailbox_t::application_dispatch_t &dispatch,
                             std::shared_ptr<runtime::serial_execution_queue_t> gate = {},
                             std::shared_ptr<stateful::relocation_seal_binding_t> restoring = {});
    bool
    dispatch_stateful_delivery (const stateful::object_ref_t &object,
                                stateful::stateful_delivery_t delivery,
                                std::function<void ()> before_application_handler,
                                std::string actor_type,
                                const mesh::service_mailbox_t::application_dispatch_t &dispatch);
    task_t<bool> dispatch_bound_session_send (mesh::service_mailbox_record_t &record);
    task_t<void> complete_bound_session_send (std::shared_ptr<application_claim_batch_t> batch,
                                              std::size_t index,
                                              task_t<bool> delivery,
                                              std::shared_ptr<void> reservation);

    host_options_t _options;
    // A local admission can report a drop after the host is gone; its callbacks share
    // this one immutable copy instead of copying the options for every record.
    const std::shared_ptr<const dispatch_options_t> _local_drop_dispatch_options{
      std::make_shared<const dispatch_options_t> (_options.mesh.dispatch)};
    instance_spot_metrics_t _instance_activation_metrics{_options.mesh.descriptor.mesh_name};
    std::function<bool ()> _flow_capture;
    detail::delay_owner_t *_delay_owner = nullptr;
    std::string _entry_spot_id;
    std::shared_ptr<mesh::raw_mesh_node_owner_t> _transport;
    std::unique_ptr<stateful::raw_relocation_replay_coordinator_t> _relocation_wire;
    std::unique_ptr<stateful::raw_stateful_dispatch_t> _stateful_dispatch;
    // The lease observation of this node; local publication reads its source original from it.
    std::function<std::shared_ptr<const location_owner_token_t> ()> _local_lease_observation;
    stateful::stateful_object_runtime_t _objects;
    stateful::stream_session_registry_t _sessions;
    std::unique_ptr<stateful::maintenance_runtime_t> _maintenance;
    std::unique_ptr<stateful::host_maintenance_runtime_t> _termination;
    std::shared_ptr<zlink::framework::location_repository_t> _user_spot_store;
    user_spot_materializer_t _user_spot_materializer;
    user_spot_closer_t _user_spot_closer;
    spot_route_fence_resolver_t _spot_route_fence_resolver;
    actor_destroy_target_t _actor_destroy_target;
    actor_left_target_t _actor_left_target;
    actor_create_operation_target_t _actor_create_target;
    actor_join_operation_target_t _actor_join_target;
    actor_join_relocation_prepare_validator_t _actor_join_relocation_prepare_validator;
    actor_join_recovery_consumer_t _actor_join_recovery_consumer;
    actor_join_recovery_rollback_t _actor_join_recovery_rollback;
    std::function<task_t<void> ()> _discard_unclaimed_actor_join_admissions;
    actor_relocation_authority_resolver_t _actor_relocation_authority_resolver;
    actor_join_committed_authority_adopter_t _actor_join_committed_authority_adopter;
    std::shared_ptr<const instance_spot_activation_materializer_t> _instance_spot_materializer;
    std::map<std::string, std::shared_ptr<instance_activation_operation_t>>
      _instance_spot_activation_admissions;
    std::function<std::optional<location_owner_token_t> ()> _instance_spot_owner;
    std::function<std::optional<location_owner_token_t> ()> _session_route_owner_resolver;
    std::function<void (const protocol::message_follow_notice_t &)> _message_follow_handler;
    std::shared_ptr<const bound_session_operations_t> _bound_session_operations;
    std::function<void (const protocol::session_relocation_route_t &)>
      _late_session_route_update_reporter;
    std::mutex _owned_infrastructure_mutex;
    std::condition_variable _owned_infrastructure_changed;
    std::size_t _owned_infrastructure_task_count = 0;
    bool _owned_infrastructure_closing = false;
    using session_seal_local_completion_t = std::function<void (
      foundation::operation_terminal_t, std::optional<protocol::session_relocation_sealed_t>)>;
    struct session_seal_terminal_record_t
    {
        protocol::session_relocation_seal_t seal;
        protocol::session_relocation_sealed_t sealed;
        stateful::stream_barrier_t barrier;
        std::chrono::steady_clock::time_point expires_at{};
        bool consumed = false;
        bool ready = false;
        std::vector<std::uint8_t> response_routing_id;
        std::vector<session_seal_local_completion_t> local_completions;
    };
    using session_relocation_key_t = std::tuple<std::uint64_t, std::uint64_t, std::string>;
    std::map<session_relocation_key_t, session_seal_terminal_record_t> _session_seal_terminals;
    std::map<session_relocation_key_t,
             std::pair<protocol::session_relocation_seal_t, session_relocation_seal_result_t>>
      _session_journal_terminals;
    task_t<std::pair<bool, std::optional<protocol::session_relocation_sealed_t>>>
    admit_session_relocation_seal (
      const protocol::session_relocation_seal_t &seal,
      const location_owner_token_t &session_owner,
      std::vector<std::uint8_t> response_routing_id,
      session_seal_local_completion_t local_completion,
      const std::function<void (const std::vector<std::uint8_t> &)> &reconcile);
    using relocation_attempt_key_t = std::tuple<std::uint64_t, std::uint64_t, std::uint64_t>;
    task_t<std::optional<stateful::accepted_record_authority_t>>
    accept_committed_actor_message (stateful::accepted_record_authority_query_t query,
                                    live_location_reader_t &sources) const;
    struct relocation_target_attempt_t;
    task_t<bool> try_finalize_relocation_target (relocation_attempt_key_t key);
    void start_relocation_target_finalize (relocation_attempt_key_t key);
    task_t<bool> accept_relocated_instance_spot_send (
      const protocol::instance_spot_activation_header_t &header,
      const std::optional<std::map<std::string, std::string>> &metadata,
      const protocol::application_payload_t &payload,
      const std::vector<std::uint8_t> &peer,
      std::uint64_t peer_generation);
    static protocol::frozen_application_record_t
    freeze_ready_instance_spot (const protocol::instance_activation_message_t &command,
                                protocol::request_source_fence_t source,
                                bool capture_flow);
    bool normalize_relocation_target (const relocation_target_attempt_t &attempt);
    bool target_owner_lease_live (const relocation_target_attempt_t &attempt) const noexcept;
    bool can_retry_committed_relocation_target (
      const relocation_target_attempt_t &attempt) const noexcept;
    task_t<bool> retire_committed_relocation_target (relocation_attempt_key_t key,
                                                     const relocation_target_attempt_t &attempt,
                                                     bool release_join_recovery);
    task_t<bool> finish_relocation_target (relocation_attempt_key_t key,
                                           const relocation_target_attempt_t &attempt,
                                           bool normalize);
    void record_relocation_target_resume (stateful::object_kind_t kind,
                                          std::chrono::steady_clock::time_point committed_at);
    enum class relocation_target_phase_t
    {
        waiting_cutover,
        cutover_received,
        dispatch_open
    };
    void submit_relocation_session_routes (relocation_attempt_key_t key);
    void flush_pending_session_relocation_seals ();
    /* Target authority settlement (01 §10): the original NewOwner CAS commits,
     * is resubmitted (retry) while the Store names the source at the expected
     * StoreVersion and the target lease is live, or ends the staging
     * (discard) on a source Preserve fence or target lease loss. */
    enum class relocation_target_settlement_t
    {
        committed,
        retry,
        discard,
        authority_missing,
        reply_batch_rejected
    };
    relocation_target_settlement_t
    submit_relocation_target_authority (relocation_target_attempt_t &attempt) noexcept;
    relocation_target_settlement_t
    commit_relocation_target_authority (relocation_target_attempt_t &attempt) noexcept;
    static stateful::relocation_authority_fence_t
    relocation_target_fence (const relocation_target_attempt_t &attempt);
    relocation_target_settlement_t
    observe_relocation_target (const stateful::relocation_authority_fence_t &fence,
                               bool contended = false) const noexcept;
    bool
    adopt_committed_session_route_authorities (relocation_target_attempt_t &attempt) const noexcept;
    struct pending_relocation_assembly_t;
    using participant_key_t = std::pair<stateful::object_kind_t, std::string>;
    struct prepared_actor_t
    {
        stateful::relocation_authority_fence_t fence;
        std::string version;
    };
    struct relocation_target_attempt_t
    {
        std::vector<participant_key_t> participants;
        std::shared_ptr<prepared_actor_t> prepared_actor;
        std::size_t waiters = 0;
        std::chrono::steady_clock::time_point warning_at{};
        bool adoption_only = false;
        struct session_route_state_t
        {
            protocol::session_relocation_route_t route;
            bool completed = false;
            /* Set before the one-way send is dispatched so a re-entry for
             * the same key (see submit_relocation_session_routes) never
             * dispatches command 44 a second time for this route, even if
             * the first send failed. */
            bool send_attempted = false;
            /* Bounded record of a failed one-way send: this state lives
             * inside _relocation_target_attempts, which is itself bounded
             * by the attempt authority settlement, so this is not unbounded
             * ad-hoc logging. Dispatch diagnostics use the host's existing
             * mesh dispatch options; this retained state belongs to the
             * relocation attempt settlement. */
            bool send_failed = false;
        };
        protocol::relocation_prepare_t prepare;
        std::shared_ptr<const pending_relocation_assembly_t> pending;
        std::shared_ptr<std::vector<store_put_t>> replies;
        stateful::relocation_restore_identity_t restore_identity;
        std::vector<stateful::object_ref_t> sources;
        std::vector<stateful::object_ref_t> targets;
        std::vector<std::optional<authority_snapshot_t>> ready;
        std::vector<protocol::relocation_object_t> wire_objects;
        std::shared_ptr<stateful::relocation_seal_binding_t> spot_restore;
        std::optional<stateful::aggregate_relocation_fence_t> authority_fence;
        std::vector<std::uint64_t> planned_target_owner_generations;
        std::vector<session_route_state_t> session_routes;
        relocation_target_phase_t phase = relocation_target_phase_t::waiting_cutover;
        struct captured_request_t
        {
            stateful::object_kind_t kind;
            std::string key;
            std::shared_ptr<task_completion_source_t<void>> delivery;
        };
        std::vector<captured_request_t> captured_requests;
        // The next attempt management tick: before cutover the
        // RelocationCutoverWaitTimeout Warning and later authority reads that
        // only end staging; after cutover the next target CAS submission.
        std::chrono::steady_clock::time_point next_finalize_at{};
        // Publication or staging cleanup completes the same terminal awaited by shutdown.
        std::shared_ptr<task_completion_source_t<void>> terminal;
        /* The cutover_timeout Warning was recorded (once per attempt). */
        bool cutover_warned = false;
        bool requires_join_dispatch_open = false;
        bool join_dispatch_opened = false;
        bool ready_fences_confirmed = false;
        bool spot_restore_dispatched = false;
        /* Pre-boundary relay records in receive order, each kept as its own
         * accepted record (no content deduplication). A retransmitted batch
         * arrives whole right before its cutover, so the cutover's declared
         * count selects that batch as the received suffix and replaces any
         * partial earlier copy (28 §4.4). Records are staged only after the
         * cutover verifies. */
        std::vector<std::tuple<stateful::object_ref_t, protocol::relocation_data_t, std::uint64_t>>
          boundary_batch;
        /* S2 (owner CAS confirmed) for the target-resume interval. */
        std::chrono::steady_clock::time_point authority_committed_at{};
    };
    /* One relocationState assembly per exact identity between the Restore
     * request and its relay-ready (or explicit failure) reply. */
    struct pending_relocation_assembly_t
    {
        protocol::relocation_prepare_t prepare;
        mesh::service_mailbox_record_t request;
        stateful::relocation_state_assembly_t assembly;
        std::chrono::steady_clock::time_point expires_at{};
        std::shared_ptr<task_completion_source_t<void>> ready =
          std::make_shared<task_completion_source_t<void>> ();
        std::shared_ptr<std::stop_source> cancellation = std::make_shared<std::stop_source> ();
    };
    struct relocation_assembly_staging_t
    {
        std::shared_ptr<std::vector<store_put_t>> replies =
          std::make_shared<std::vector<store_put_t>> ();
        std::vector<stateful::frozen_object_state_t> frozen;
        std::vector<stateful::object_ref_t> sources;
        std::vector<stateful::object_ref_t> targets;
        std::vector<protocol::relocation_object_t> wire_objects;
        std::vector<protocol::session_relocation_route_t> session_routes;
        stateful::relocation_restore_identity_t restore_identity;
        std::shared_ptr<stateful::relocation_seal_binding_t> spot_restore;
    };
    std::map<relocation_attempt_key_t, pending_relocation_assembly_t> _relocation_assemblies;
    static constexpr auto relocation_assembly_retention = std::chrono::seconds (10);
    task_t<void>
    complete_relocation_assembly (relocation_attempt_key_t key,
                                  std::shared_ptr<pending_relocation_assembly_t> pending);
    task_t<void>
    reply_relocation_assembly_failure (relocation_attempt_key_t key,
                                       std::shared_ptr<const pending_relocation_assembly_t> pending,
                                       protocol::pb::FrameworkErrorCode code);
    void
    reply_relocation_assembly_failure (const pending_relocation_assembly_t &pending,
                                       protocol::pb::FrameworkErrorCode code =
                                         protocol::pb::FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST);
    task_t<void> rollback_actor_join_recoveries (
      const std::vector<std::pair<std::string, stateful::object_ref_t>> &consumed,
      const protocol::relocation_prepare_t &prepare);
    void
    discard_relocation_assembly_staging (const pending_relocation_assembly_t &pending,
                                         const relocation_assembly_staging_t &staging) noexcept;
    void unregister_relocation_wire_targets (
      const protocol::relocation_id_t &relocation,
      std::uint64_t target_attempt_generation,
      const std::vector<protocol::relocation_object_t> &wire_objects) noexcept;
    std::optional<stateful::actor_relocation_spot_t>
    actor_relocation_target_spot (const stateful::object_ref_t &target,
                                  const protocol::relocation_prepare_t &prepare) const;
    task_t<bool>
    restore_relocation_assembly (std::shared_ptr<const pending_relocation_assembly_t> pending,
                                 std::shared_ptr<const relocation_assembly_staging_t> staging,
                                 const std::optional<stateful::actor_relocation_spot_t> &spot);
    void request_peer_reconcile (
      const std::vector<std::uint8_t> &target,
      std::uint64_t generation,
      const std::function<void (const std::vector<std::uint8_t> &)> &reconcile);
    task_t<void> await_relocation_session_routes (
      std::shared_ptr<const pending_relocation_assembly_t> pending,
      const std::vector<protocol::session_relocation_route_t> &routes);
    task_t<void>
    finish_relocation_assembly (relocation_attempt_key_t key,
                                std::shared_ptr<const pending_relocation_assembly_t> pending,
                                std::shared_ptr<relocation_assembly_staging_t> staging);
    task_t<bool> submit_relocation_ready_reply (protocol::relocation_prepare_t prepare,
                                                const mesh::service_mailbox_record_t &request);
    void observe_relocation_ready (std::shared_ptr<task_completion_source_t<void>> ready,
                                   mesh::service_mailbox_record_t request,
                                   protocol::relocation_prepare_t prepare);
    task_t<bool>
    activate_relocation_assembly (const relocation_attempt_key_t &key,
                                  std::shared_ptr<const pending_relocation_assembly_t> pending,
                                  std::shared_ptr<relocation_assembly_staging_t> staging);
    bool register_relocation_target_queue (const protocol::relocation_prepare_t &prepare,
                                           const stateful::object_ref_t &target,
                                           const protocol::relocation_object_t &wire_object,
                                           std::uint64_t participant_id);
    task_t<bool> stage_relocation_record (const stateful::object_ref_t &target,
                                          protocol::relocation_data_t &data,
                                          std::uint64_t participant_id,
                                          const location_owner_token_t &writer,
                                          std::vector<store_put_t> &accepted,
                                          std::optional<std::size_t> payload_bytes = {});
    relocation_completion::repository_t &relocation_replies () const;
    bool
    register_relocation_completion (relocation_completion::row_t identity,
                                    const protocol::request_source_fence_t &source,
                                    protocol::reply_relay_t relay,
                                    const std::optional<protocol::application_payload_t> &reply,
                                    std::function<bool ()> binding_turn = {});
    task_t<void> poll_relocation_target_attempts ();
    static bool relocation_target_wire_ready (const relocation_target_attempt_t &attempt) noexcept;
    static bool relocation_target_terminal (const relocation_target_attempt_t &attempt);
    static bool relocation_target_holds_publication (const relocation_target_attempt_t &attempt);
    static std::optional<relocation_target_attempt_t>
    take_relocation_target_discard (relocation_target_attempt_t &attempt);
    task_t<void>
    discard_unverified_relocation_targets (std::vector<relocation_attempt_key_t> observed = {});
    task_t<void> discard_relocation_target_attempts (
      std::vector<relocation_target_attempt_t> attempts,
      std::optional<framework_exception_t> failure = std::nullopt);
    // Owned by the terminal lane, including the interval spent rolling back off-lane.
    std::map<participant_key_t, relocation_attempt_key_t, stateful::relocation_object_key_less_t>
      _relocation_participants;
    void release_participants_on_lane (const relocation_attempt_key_t &key,
                                       relocation_target_attempt_t &attempt);
    task_t<bool> claim_relocation_participants (
      const relocation_attempt_key_t &key,
      const pending_relocation_assembly_t &pending,
      const std::vector<stateful::relocation_participant_identity_t> &inventory);
    void register_actor_discard (relocation_target_attempt_t &attempt);
    task_t<void> settle_actor_discard (std::shared_ptr<prepared_actor_t> prepared,
                                       task_t<void> released,
                                       std::stop_token stop);
    std::mutex _actor_discard_mutex;
    std::set<std::shared_ptr<task_completion_source_t<void>>> _actor_discards;
    mutable std::mutex _relocation_ready_reply_mutex;
    bool _relocation_ready_replies_sealed = false;
    std::optional<std::chrono::steady_clock::time_point> _relocation_ready_reply_deadline;
    std::set<std::shared_ptr<task_completion_source_t<void>>> _relocation_ready_replies;
    std::map<relocation_attempt_key_t, relocation_target_attempt_t> _relocation_target_attempts;
    std::function<void ()> _finishing_relocation_target_wait_observer;
    std::shared_ptr<stateful::authority_relocation_port_t> _relocation_authority;
    std::shared_ptr<stateful::aggregate_authority_port_t> _aggregate_relocation_authority;
    /* Cutover wait measured from the relay-ready reply
     * (relocation_cutover_wait_timeout snapshot, default 1000 ms). */
    std::chrono::milliseconds _relocation_cutover_wait{1000};
    std::shared_ptr<runtime::relocation_metrics_t> _relocation_metrics;
    std::map<std::string, std::shared_ptr<runtime::instance_spot_admission_metrics_t>>
      _instance_admission_metrics;
    relocation_target_metrics_t _relocation_target_metrics;
    struct user_spot_terminal_record_t
    {
        protocol::service_command_t kind = protocol::service_command_t::kUserSpotCreate;
        std::uint64_t attempt_id = 0;
        std::uint64_t deadline_unix_ms = 0;
        std::vector<std::uint8_t> request_fingerprint;
        // Empty while the operation runs; its one terminal result afterwards.
        using reply_t = std::variant<std::monostate,
                                     protocol::user_spot_create_reply_t,
                                     protocol::user_spot_close_reply_t>;
        result_t<reply_t> reply = result_t<reply_t>::success ({});
        std::optional<protocol::application_payload_t> application_reply;
        // Retransmissions of the running operation, with their correlations.
        // They receive the same terminal result (§7.1 operation ID).
        std::vector<
          std::pair<std::shared_ptr<const mesh::service_mailbox_reply_target_t>, std::uint64_t>>
          waiting;
    };
    using user_spot_create_waiters_t = std::vector<
      std::pair<std::shared_ptr<const mesh::service_mailbox_reply_target_t>, std::uint64_t>>;
    bool register_or_join_user_spot_create_attempt_on_lane (
      const std::string &operation_key,
      std::uint64_t deadline_unix_ms,
      std::shared_ptr<const mesh::service_mailbox_reply_target_t> reply_source,
      std::uint64_t correlation,
      std::uint64_t &attempt_id);
    void erase_user_spot_create_attempt (const std::string &operation_key,
                                         std::uint64_t attempt_id,
                                         user_spot_create_waiters_t *waiting = nullptr);
    std::map<std::string, user_spot_terminal_record_t> _user_spot_terminals;
    std::uint64_t _next_user_spot_create_attempt_id = 1;
    std::shared_ptr<unconfirmed_reservation_tracker_t> _target_reservation_tracker;
    std::function<std::optional<location_owner_token_t> ()> _target_reply_owner;
    std::function<bool ()> _target_owns_live;
    std::function<std::function<void ()> (std::function<void ()>)> _target_on_owner_lease_ended;
    std::function<task_t<void> (discarded_reservation_t)> _target_cleanup_reservation;
    std::function<void ()> _maintenance_closing;

    mutable runtime::state_lane_t _relocation_session_terminal_lane;
    // Earliest instant relocation assembly expiry, target finalize polling or
    // session seal flushing can be due, written on the terminal lane. A lane
    // turn that can make that work due earlier resets it to due_now; an
    // unsettled seal keeps it due_now because its readiness is polled.
    static constexpr std::chrono::steady_clock::rep relocation_due_now =
      std::numeric_limits<std::chrono::steady_clock::rep>::min ();
    static constexpr std::chrono::steady_clock::rep relocation_never_due =
      std::numeric_limits<std::chrono::steady_clock::rep>::max ();
    mutable std::atomic<std::chrono::steady_clock::rep> _relocation_next_due{relocation_due_now};
    bool relocation_management_due (std::chrono::steady_clock::time_point now) const noexcept;
    void publish_relocation_next_due_on_lane () const;
    // Every write on the terminal lane that adds work or sets a deadline
    // lowers the bound through this one rule; the scan raises it again.
    void lower_relocation_next_due_on_lane (std::chrono::steady_clock::rep due) const noexcept
    {
        if (due < _relocation_next_due.load (std::memory_order_relaxed))
            _relocation_next_due.store (due, std::memory_order_release);
    }
    void
    lower_relocation_next_due_on_lane (std::chrono::steady_clock::time_point due) const noexcept
    {
        lower_relocation_next_due_on_lane (due.time_since_epoch ().count ());
    }
    // The one writer of a target attempt's next finalize instant: it lowers
    // the published bound in the same terminal lane turn.
    void
    set_relocation_finalize_at_on_lane (relocation_target_attempt_t &attempt,
                                        std::chrono::steady_clock::time_point at) const noexcept
    {
        attempt.next_finalize_at = at;
        lower_relocation_next_due_on_lane (at);
    }

    mutable runtime::state_lane_t _user_spot_terminal_lane;
    mutable std::mutex _mutex;

    mutable runtime::state_lane_t _lifecycle_configuration_lane;

    mutable runtime::state_lane_t _local_dispatch_completion_lane;
    std::deque<mesh::service_mailbox_application_t> _local_application_dispatches;
    relocation_gate_t _relocation_gate;
    native_spot_target_t _native_spot_target;
    mesh::service_mailbox_t::application_dispatch_t _relocation_resume;
    void publish_local_application (mesh::service_mailbox_application_t dispatch);
    task_t<void> ingest_cut_original (stateful::object_ref_t owner,
                                      mesh::service_mailbox_record_t original);
    // dispatch is the query of the shared original application, which stays read-only until
    // the state lane takes the original; original receives the taken record.
    task_t<std::optional<stateful::object_ref_t>>
    accept_local_application (stateful::raw_stateful_dispatch_t::ingress_original_t ingress,
                              local_application_dispatch_t dispatch,
                              std::shared_ptr<const local_application_dispatch_t> application,
                              std::optional<mesh::request_source_t> source_original,
                              std::optional<mesh::service_mailbox_record_t> &original);
    void
    admit_local_application (local_application_dispatch_t dispatch,
                             const std::shared_ptr<application_job_queue_t::waiter_t> &waiter = {},
                             std::shared_ptr<task_completion_source_t<void>> admitted = {});
    std::function<task_t<void> ()>
    local_request_wait_cleanup (const std::shared_ptr<application_job_queue_t::waiter_t> &waiter);
    task_t<void>
    enqueue_local_multicast (task_t<std::vector<stateful::multicast_target_t>> target_snapshot,
                             std::string channel_name,
                             std::string topic,
                             std::vector<zlink::message_t> parts,
                             std::shared_ptr<const std::map<std::string, std::string>> metadata,
                             zlink::routing_id_t source_node,
                             std::function<void ()> before_application_handler = {},
                             application_job_queue_t::permit_t application_permit = {});
    std::map<std::string, std::pair<std::string, stateful::object_ref_t>> _actors;

    mutable runtime::state_lane_t _spot_actor_index_lane;

    struct outbound_order_gate_t
    {
        std::mutex mutex;
        stateful::stream_session_registry_t *sessions = nullptr;
    };
    std::shared_ptr<outbound_order_gate_t> _outbound_order_gate =
      std::make_shared<outbound_order_gate_t> ();
    std::unique_ptr<completion_owner_t> _completion_owner;
    bool _started = false;
    bool _closing = false;
    std::function<std::chrono::steady_clock::time_point ()> _location_execution_clock;
    std::function<task_t<runtime::serial_execution_queue_t::ready_confirmation_t> (
      stateful::object_ref_t)>
      _store_ready_observer;
    std::function<object_creation_t ()> _begin_creation;
};

zlink::submit_result_t reply (const reply_token_t &token,
                              const std::vector<zlink::message_t> &parts);
zlink::submit_result_t reply (const reply_token_t &token, std::vector<zlink::message_t> &&parts);
bool actor_join_reply (const reply_token_t &token,
                       result_t<actor_join_result_t> result,
                       const std::vector<zlink::message_t> &parts);

using mesh_node_t = public_host_runtime_t;
using spot_t = spot_handle_t;
using actor_t = actor_handle_t;

} // namespace zlink::framework::runtime::host
