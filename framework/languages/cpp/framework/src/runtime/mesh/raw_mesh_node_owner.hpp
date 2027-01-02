/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include "runtime/stateful/outbound_turn.hpp"

#include "runtime/backend/raw_route_port.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/diagnostics/mesh_request_metrics.hpp"

#include <opentelemetry/metrics/async_instruments.h>
#include "runtime/execution/state_lane.hpp"
#include "runtime/foundation/operation_registry.hpp"
#include "runtime/mesh/service_liveness_registry.hpp"
#include "runtime/mesh/service_mailbox.hpp"
#include "runtime/locations/location_records.hpp"
#include "runtime/locations/location_repository_values.hpp"
#include "runtime/mesh/service_topology_registry.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>

#include <atomic>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <exception>
#include <memory>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <tuple>
#include <vector>

namespace zlink
{
class context_t;
class poller_t;
class router_socket_t;
}

namespace zlink::framework
{
struct mesh_peer_connection_t;
namespace detail
{
std::uint64_t next_connection_intent_id ();
class stream_reply_submission_t;
}
}

namespace zlink::framework::runtime
{
class live_location_reader_t;
}

namespace zlink::framework::runtime::mesh
{

enum class raw_mesh_pump_result_t
{
    no_data,
    infrastructure,
    application,
    backpressured,
    protocol_error
};

struct raw_mesh_node_options_t
{
    service_node_descriptor_t descriptor;
    std::optional<std::string> advertise_host;
    std::optional<std::chrono::milliseconds> receive_timeout;
    zlink::auto_hwm_profile auto_hwm_profile = zlink::auto_hwm_profile::balanced;
    std::shared_ptr<application_job_queue_t> application_jobs;
    std::shared_ptr<std::atomic_bool> shutdown_admission_seal;
    dispatch_options_t dispatch;
    std::vector<std::string> metric_channel_names;
    std::string metric_source = "manual";
    std::shared_ptr<runtime_failure_collector_t> runtime_failures;
    metric_provider_t metric_provider = noop_metric_provider ();
    // The Location runtime of a host that uses a Store sets these three. They must not throw. The
    // first two run on the receive thread outside the lane.
    // The Store time that goes into an ACK (execution_right_t::direct_store_time).
    std::function<std::optional<store_time_t> ()> store_time;
    // Every received ACK of a current or ended admission: the node, its connection ID, the
    // confirmation number of the answered probe or 0, and the Store time of the peer
    // (execution_right_t::probe_acknowledged).
    std::function<void (const std::vector<std::uint8_t> &,
                        std::span<const std::uint8_t>,
                        std::uint64_t,
                        const std::optional<store_time_t> &)>
      probe_acknowledged;
    // A connection became ready or stopped being so (execution_right_t::peer_ready, peer_closed).
    // Runs on the lane, before a probe of a new connection is sent.
    service_topology_registry_t::peer_changed_t peer_changed;
};

/* Outcome of an exact-identity-fenced relocationPrepare(40) round trip
 * (spec 15 §4.2 / spec 28). Exactly one of ready/failed is set for a usable
 * reply whose identity fields (relocation, target_attempt_generation,
 * coordinator, target, object) match the sent prepare; both are unset for
 * no reply, a transport failure, a malformed decode, or a reply whose
 * identity does not match — a stale/wrong-attempt reply must not resolve
 * this call (spec 15 §4.2 "이전 identity의 늦은 chunk와 Restore는 조립에
 * 연결하지 않고 폐기한다"). Both unset is deliberately the same shape a
 * caller already treats as "no result" so this stays a source-compatible
 * refinement, not a new failure mode to handle — the point is that an
 * identity-matched relocationFailed(53) is no longer silently collapsed
 * into that same "no result" bucket the way a genuine timeout is. */
struct relocation_prepare_response_t
{
    std::optional<protocol::relocation_ready_t> ready;
    std::optional<protocol::relocation_failed_t> failed;
    bool shutting_down = false;
    std::optional<framework_error_kind_t> failure_kind;
};

/* actorJoin(28) originate outcome. Spec 32 §5 requires the semantic owner
 * to complete with a distinct ErrorKind per failure class, so the transport
 * call must not collapse timeout, transport loss, and malformed replies
 * into one "no result" bucket: `failure` is meaningful when `reply` is
 * empty and classifies the outcome (deadline expiry vs. routing/transport
 * unavailability vs. a malformed or identity-mismatched wire reply). On
 * success the decoded application reply frame travels alongside the tail
 * instead of being validated-then-discarded at decode. */
enum class actor_join_wire_failure_t
{
    unavailable,
    deadline_exceeded,
    protocol_error,
    shutting_down
};

struct actor_join_wire_outcome_t
{
    std::optional<protocol::actor_join_reply_tail_t> reply;
    std::optional<protocol::application_payload_t> application_reply;
    actor_join_wire_failure_t failure = actor_join_wire_failure_t::unavailable;
};

class raw_mesh_node_owner_t
{
    friend state_lane_t &auto_connect_owner_lane (raw_mesh_node_owner_t &owner)
    {
        return owner._lane;
    }

  public:
    explicit raw_mesh_node_owner_t (raw_mesh_node_options_t options,
                                    std::shared_ptr<zlink::context_t> context = {});
    ~raw_mesh_node_owner_t () noexcept;

    const dispatch_options_t &dispatch_options () const noexcept { return _options.dispatch; }

    // Identity fields are fixed for this native lifecycle and seed its transport.
    const service_node_descriptor_t &startup_descriptor () const noexcept
    {
        return _options.descriptor;
    }

    raw_mesh_node_owner_t (const raw_mesh_node_owner_t &) = delete;
    raw_mesh_node_owner_t &operator= (const raw_mesh_node_owner_t &) = delete;

    void start ();
    void disable_shutdown_linger () noexcept;
    void
    close (std::optional<std::chrono::steady_clock::time_point> shutdown_deadline = std::nullopt);
    bool started () const noexcept;

    std::string endpoint () const;
    zlink::context_t &context ();
    service_topology_registry_t &topology () noexcept;
    // Reads the local descriptor, applies `change` (which raises the revision),
    // publishes it, and submits the UPDATE to every admitted peer in one owner
    // turn (wire-protocol §4 DescriptorRevision ordering).
    service_node_descriptor_t
    publish_descriptor_update (const std::function<void (service_node_descriptor_t &)> &change);
    std::size_t cancel_unsent_operations (std::chrono::steady_clock::time_point deadline =
                                            std::chrono::steady_clock::time_point::min ()) noexcept;
    task_t<void> publish_draining ();
    service_liveness_registry_t &liveness () noexcept;
    service_mailbox_t &mailbox () noexcept;

    bool connect_peer (const std::string &endpoint,
                       std::optional<service_node_descriptor_t> expected_descriptor = std::nullopt);
    void disconnect_peer (const std::string &endpoint) noexcept;
    bool disconnect_peer (const std::vector<std::uint8_t> &expected_routing_id,
                          const std::string &endpoint) noexcept;
    bool connect_peer_endpoint (const std::string &endpoint,
                                std::optional<zlink::routing_id_t> expected,
                                std::uint64_t expected_lifecycle_generation,
                                std::string security_identity,
                                bool automatic);
    void disconnect_peer_endpoint (const std::string &endpoint) noexcept;
    bool disconnect_peer_endpoint (const std::vector<std::uint8_t> &expected_routing_id,
                                   const std::string &endpoint) noexcept;
    void connect_peer_intent (const std::string &endpoint,
                              std::optional<zlink::routing_id_t> expected,
                              std::uint64_t expected_lifecycle_generation,
                              std::string security_identity,
                              bool automatic);
    void connect_peer_intent (const mesh_peer_connection_t &configured);
    void disconnect_peer_intent (const std::string &endpoint);
    void disconnect_peer_intent (const zlink::routing_id_t &expected_routing_id,
                                 const std::string &endpoint,
                                 bool automatic);
    task_t<void> connect_peer_intent_async (std::string endpoint,
                                            std::optional<zlink::routing_id_t> expected,
                                            std::uint64_t expected_lifecycle_generation,
                                            std::string security_identity,
                                            bool automatic);
    task_t<void> disconnect_peer_intent_async (zlink::routing_id_t expected_routing_id,
                                               std::string endpoint,
                                               bool automatic);
    task_t<void> expect_peer_async (service_node_descriptor_t expected_descriptor);
    task_t<void> forget_peer_async (std::vector<std::uint8_t> node_routing_id,
                                    std::string endpoint);
    void clear_peer_connection_intents ();
    void expect_peer (service_node_descriptor_t expected_descriptor);
    // The auto-connect owner's per-peer reconcile request (MeshNode 7.1).
    using peer_reconcile_t = std::function<void (const std::vector<std::uint8_t> &)>;
    void configure_peer_reconcile (peer_reconcile_t request);
    peer_reconcile_t peer_reconcile () const;
    void configure_request_sources (
      live_location_reader_t *sources,
      std::function<std::shared_ptr<const location_owner_token_t> ()> local_lease = {});
    live_location_reader_t *request_sources () const noexcept { return _request_sources; }
    // A local publication keeps its own node and lease observation (Location §9.3).
    static std::optional<request_source_t>
    local_accepted_source (const std::vector<std::uint8_t> &rid,
                           std::uint64_t generation,
                           const local_request_source_t &local);
    void forget_peer (const std::vector<std::uint8_t> &node_routing_id,
                      const std::string &endpoint);
    void retire_ended_admission (const std::vector<std::uint8_t> &node_routing_id,
                                 std::uint64_t lifecycle_generation = 0);
    void retire_missing_manual_peer_admissions ();
    peer_admission_result_t admit_peer (service_node_descriptor_t descriptor,
                                        std::vector<std::uint8_t> connection_id,
                                        service_liveness_registry_t::clock_t::time_point now);
    task_t<bool> send_to_node (const std::vector<std::uint8_t> &target_routing_id,
                               protocol::application_payload_t application_payload);
    task_t<zlink::submit_result_t>
    send_to_node_result (std::span<const std::uint8_t> target_routing_id,
                         protocol::application_payload_t application_payload);
    static zlink::message_t
    prepare_logical_multicast (const std::string &channel_name,
                               const std::string &topic,
                               const std::string &source_spot_id,
                               const protocol::application_payload_t &application_payload,
                               const std::map<std::string, std::string> &metadata);
    task_t<zlink::submit_result_t>
    send_logical_multicast (const std::vector<std::uint8_t> &target_routing_id,
                            const zlink::message_t &prepared);
    task_t<bool> request_to_node (std::span<const std::uint8_t> target_routing_id,
                                  const protocol::application_payload_t &application_payload,
                                  std::chrono::milliseconds timeout,
                                  foundation::operation_registry_t::callback_t &&callback,
                                  std::optional<std::uint64_t> correlation = std::nullopt,
                                  std::shared_ptr<task_completion_source_t<void>> admitted = {});
    zlink::submit_result_t
    node_request_submission_result (std::span<const std::uint8_t> target_routing_id,
                                    bool accepted) const;
    void submit_node_request (std::span<const std::uint8_t> target_routing_id,
                              const protocol::application_payload_t &application_payload,
                              std::chrono::milliseconds timeout,
                              foundation::operation_registry_t::callback_t &&callback,
                              std::shared_ptr<task_completion_source_t<void>> admitted);
    task_t<bool> request_to_channel (const std::string &channel_name,
                                     const protocol::application_payload_t &application_payload,
                                     std::chrono::milliseconds timeout,
                                     foundation::operation_registry_t::callback_t callback,
                                     std::optional<std::uint64_t> correlation = std::nullopt);
    bool reply (service_mailbox_reply_view_t request,
                const protocol::application_payload_t &application_payload);
    bool reply_bound_session_replied (service_mailbox_reply_view_t request);
    bool reply_failure (service_mailbox_reply_view_t request,
                        std::uint32_t terminal_result,
                        std::uint32_t failure_code);
    task_t<std::size_t> expire_requests (foundation::operation_registry_t::clock_t::time_point now);
    task_t<std::optional<std::uint64_t>> next_operation_sequence_async ();
    using local_operation_reservation_t =
      std::pair<foundation::call_id_t, std::shared_ptr<detail::backend::raw_route_port_t>>;
    task_t<std::optional<local_operation_reservation_t>>
    prepare_local_operation_async (std::optional<foundation::call_id_t> requested = std::nullopt);
    bool register_prepared_local_operation (
      const local_operation_reservation_t &reservation,
      foundation::operation_registry_t::clock_t::time_point deadline,
      foundation::operation_registry_t::callback_t &&callback,
      mesh_request_surface_t request_surface = mesh_request_surface_t::none,
      bool submitted = false);
    task_t<std::optional<foundation::call_id_t>> register_local_operation_async (
      foundation::operation_registry_t::clock_t::time_point deadline,
      foundation::operation_registry_t::callback_t callback,
      std::optional<foundation::call_id_t> requested = std::nullopt,
      mesh_request_surface_t request_surface = mesh_request_surface_t::none,
      bool submitted = false);
    bool complete_local_operation (
      const foundation::call_id_t &operation,
      foundation::operation_registry_t::before_dispatch_t before_dispatch = {});
    bool complete_local_operation_async (const foundation::call_id_t &operation,
                                         std::function<task_t<void> ()> before_dispatch);
    bool
    fail_local_operation (const foundation::call_id_t &operation,
                          foundation::operation_terminal_t terminal,
                          foundation::operation_registry_t::before_dispatch_t before_dispatch = {});
    bool unregister_local_operation (const foundation::call_id_t &operation) noexcept;
    std::optional<protocol::request_source_fence_t>
    relocated_request_source (const protocol::wire_operation_id_t &operation,
                              std::uint64_t reply_route_id) const;
    std::optional<protocol::request_source_fence_t> local_relocation_reply_source () const;
    bool
    authenticates_relocation_reply (const service_mailbox_record_t &record,
                                    const protocol::relocation_coordinator_fence_t &peer) const;
    bool complete_relocated_request (const protocol::reply_relay_t &relay,
                                     const std::optional<protocol::application_payload_t> &reply,
                                     std::shared_ptr<void> pre_reserved_ticket = nullptr);
    void register_local_bound_session_request (
      std::shared_ptr<foundation::operation_registry_t> operations,
      foundation::call_id_t operation,
      std::string actor_id,
      std::uint64_t object_generation,
      std::uint64_t binding_generation,
      std::uint64_t session_sequence,
      std::shared_ptr<detail::stream_reply_submission_t> reply_submission);
    void erase_local_bound_session_request (foundation::call_id_t operation) noexcept;
    std::shared_ptr<foundation::operation_registry_t> operation_registry () const
    {
        return _operations;
    }
    using operation_owner_t =
      std::pair<std::shared_ptr<foundation::operation_registry_t>, foundation::call_id_t>;
    using operation_owner_resolver_t =
      std::function<std::optional<operation_owner_t> (foundation::call_id_t, std::uint64_t)>;
    std::optional<operation_owner_t> local_operation_owner (foundation::call_id_t operation,
                                                            std::uint64_t reply_route_id) const;
    void set_operation_owner_resolver (operation_owner_resolver_t resolver);
    bool operation_pending (const foundation::call_id_t &operation) const;
    std::size_t pending_operation_count () const;
    std::size_t pending_drain_operation_count () const;
    task_t<bool> send_to_channel (const std::string &channel_name,
                                  protocol::application_payload_t application_payload);
    task_t<zlink::submit_result_t>
    send_to_channel_result (const std::string &channel_name,
                            protocol::application_payload_t application_payload);
    task_t<bool>
    send_to_spot (const std::vector<std::uint8_t> &target_routing_id,
                  const std::string &source_spot_id,
                  const protocol::spot_route_fence_t &target,
                  protocol::application_payload_t application_payload,
                  std::optional<protocol::wire_operation_id_t> operation = std::nullopt,
                  std::uint8_t message_follow_hop_count = 0);
    task_t<zlink::submit_result_t>
    send_to_spot_result (const std::vector<std::uint8_t> &target_routing_id,
                         const std::string &source_spot_id,
                         const protocol::spot_route_fence_t &target,
                         protocol::application_payload_t application_payload,
                         std::optional<protocol::wire_operation_id_t> operation = std::nullopt,
                         std::uint8_t message_follow_hop_count = 0);
    task_t<bool>
    request_to_spot (const std::vector<std::uint8_t> &target_routing_id,
                     const std::string &source_spot_id,
                     const protocol::spot_route_fence_t &target,
                     const protocol::application_payload_t &application_payload,
                     std::chrono::milliseconds timeout,
                     foundation::operation_registry_t::callback_t callback,
                     std::optional<protocol::wire_operation_id_t> operation = std::nullopt,
                     std::optional<std::uint64_t> correlation = std::nullopt,
                     std::uint8_t message_follow_hop_count = 0);
    task_t<bool> send_to_actor (
      const std::vector<std::uint8_t> &target_routing_id,
      const std::optional<std::pair<std::string, std::uint64_t>> &source_actor,
      const protocol::actor_route_fence_t &target,
      protocol::application_payload_t application_payload,
      std::optional<protocol::actor_message_header_t::bound_session_source_t> bound_session_source =
        std::nullopt,
      std::optional<protocol::wire_operation_id_t> operation = std::nullopt,
      std::uint8_t message_follow_hop_count = 0);
    task_t<zlink::submit_result_t> send_to_actor_result (
      const std::vector<std::uint8_t> &target_routing_id,
      const std::optional<std::pair<std::string, std::uint64_t>> &source_actor,
      const protocol::actor_route_fence_t &target,
      protocol::application_payload_t application_payload,
      std::optional<protocol::actor_message_header_t::bound_session_source_t> bound_session_source =
        std::nullopt,
      std::optional<protocol::wire_operation_id_t> operation = std::nullopt,
      std::uint8_t message_follow_hop_count = 0);
    using physical_receiver_t = std::function<void (
      foundation::operation_terminal_t, foundation::completion_payload_t, bool)>;
    struct bound_session_outbound_order_t
    {
        std::function<std::pair<task_t<void>, std::shared_ptr<void>> (
          const std::string &, std::uint64_t, std::uint64_t)>
          reserve_slot;
        std::function<std::pair<bool, stateful::outbound_turn_t> (
          const std::string &, std::uint64_t, std::uint64_t, const stateful::deferred_reply_t &)>
          reserve_turn;
    };
    struct actor_wire_deadline_t
    {
        enum class mode_t
        {
            compute_from_request,
            explicit_value
        };
        mode_t mode = mode_t::compute_from_request;
        std::optional<std::uint64_t> deadline_unix_ms;

        static actor_wire_deadline_t computed () noexcept { return {}; }
        static actor_wire_deadline_t relayed (std::optional<std::uint64_t> value) noexcept
        {
            return {mode_t::explicit_value, value && *value > 0 ? value : std::nullopt};
        }
        static actor_wire_deadline_t omitted () noexcept
        {
            return {mode_t::explicit_value, std::nullopt};
        }
    };
    void set_bound_session_outbound_order (bound_session_outbound_order_t order);
    task_t<bool> request_to_actor (
      const std::vector<std::uint8_t> &target_routing_id,
      const std::optional<std::pair<std::string, std::uint64_t>> &source_actor,
      const protocol::actor_route_fence_t &target,
      const protocol::application_payload_t &application_payload,
      std::chrono::milliseconds timeout,
      foundation::operation_registry_t::callback_t &&callback,
      std::optional<protocol::wire_operation_id_t> operation = std::nullopt,
      std::optional<protocol::actor_message_header_t::bound_session_source_t> bound_session_source =
        std::nullopt,
      std::optional<std::uint64_t> correlation = std::nullopt,
      std::uint8_t message_follow_hop_count = 0,
      physical_receiver_t receiver = {},
      std::shared_ptr<foundation::operation_registry_t> registered = {},
      std::optional<foundation::operation_registry_t::clock_t::time_point> deadline = {},
      foundation::operation_scope_t scope = foundation::operation_scope_t::request,
      std::shared_ptr<detail::stream_reply_submission_t> bound_session_reply_submission = {},
      actor_wire_deadline_t wire_deadline = actor_wire_deadline_t::computed ());
    task_t<zlink::submit_result_t>
    send_bound_session_result (const std::vector<std::uint8_t> &session_owner_routing_id,
                               protocol::bound_session_send_t record,
                               protocol::application_payload_t application_payload,
                               detail::backend::raw_send_stage_trace_t trace = {});
    task_t<zlink::submit_result_t> send_bound_session_reply_result (
      const std::vector<std::uint8_t> &session_owner_routing_id,
      protocol::bound_session_reply_t record,
      std::optional<protocol::application_payload_t> application_payload = std::nullopt);
    task_t<bool> request_bound_session_bind (
      const std::vector<std::uint8_t> &actor_owner_routing_id,
      protocol::bound_session_bind_t record,
      std::chrono::milliseconds timeout,
      foundation::operation_registry_t::callback_t callback,
      std::shared_ptr<task_completion_source_t<void>> admitted = {},
      foundation::operation_scope_t scope = foundation::operation_scope_t::request);
    task_t<bool>
    send_bound_session_replaced (const std::vector<std::uint8_t> &retired_session_owner_routing_id,
                                 const protocol::bound_session_replaced_t &record);
    using infrastructure_submit_t =
      std::function<bool (std::function<task_t<bool> ()>, std::function<void (result_t<void>)>)>;
    task_t<void> request_bound_session_close (protocol::bound_session_close_t record,
                                              std::chrono::milliseconds timeout,
                                              infrastructure_submit_t submit = {});
    task_t<bool> send_bound_session_unbound (protocol::bound_session_unbound_t record);
    bool reply_bound_session_bind (
      const service_mailbox_record_t &request,
      std::uint32_t terminal_result = protocol::pb::REQUEST_TERMINAL_RESULT_OK,
      std::uint32_t failure_code = protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
      std::optional<protocol::stream_bind_reply_tail_t> binding = std::nullopt);
    task_t<bool> request_user_spot_create (const std::vector<std::uint8_t> &target_routing_id,
                                           protocol::user_spot_create_header_t request,
                                           std::vector<std::uint8_t> creation_payload,
                                           std::chrono::milliseconds timeout,
                                           foundation::operation_registry_t::callback_t callback);
    task_t<bool> request_actor_create (std::vector<std::uint8_t> target_routing_id,
                                       protocol::actor_create_header_t request,
                                       std::vector<std::uint8_t> creation_payload,
                                       std::chrono::milliseconds timeout,
                                       foundation::operation_registry_t::callback_t callback);
    task_t<bool>
    request_instance_spot_activation (const std::vector<std::uint8_t> &target_routing_id,
                                      protocol::instance_spot_activation_header_t request,
                                      std::optional<std::map<std::string, std::string>> metadata,
                                      protocol::application_payload_t application_payload,
                                      std::chrono::milliseconds timeout,
                                      foundation::operation_registry_t::callback_t callback);
    task_t<bool>
    relay_instance_spot_send (protocol::instance_spot_activation_header_t header,
                              std::optional<std::map<std::string, std::string>> metadata,
                              protocol::application_payload_t application);
    task_t<bool>
    send_instance_spot_follow (const protocol::instance_spot_activation_header_t &source,
                               const protocol::spot_route_fence_t &target,
                               std::uint8_t hop,
                               std::optional<std::map<std::string, std::string>> metadata,
                               protocol::application_payload_t application);
    task_t<bool>
    send_instance_spot_activation (const std::vector<std::uint8_t> &target_routing_id,
                                   protocol::instance_spot_activation_header_t request,
                                   std::optional<std::map<std::string, std::string>> metadata,
                                   protocol::application_payload_t application_payload);
    task_t<bool> request_user_spot_close (std::vector<std::uint8_t> target_routing_id,
                                          protocol::user_spot_close_header_t request,
                                          std::chrono::steady_clock::time_point deadline,
                                          foundation::operation_registry_t::callback_t callback);
    bool reply_user_spot_create (
      service_mailbox_reply_view_t request,
      result_t<protocol::user_spot_create_reply_t> reply,
      std::optional<protocol::application_payload_t> application_reply = std::nullopt,
      std::exception_ptr local_cause = {});
    bool reply_user_spot_create (
      service_mailbox_reply_view_t request,
      const protocol::user_spot_create_reply_t &reply,
      std::optional<protocol::application_payload_t> application_reply = std::nullopt,
      std::exception_ptr local_cause = {})
    {
        return reply_user_spot_create (
          request, result_t<protocol::user_spot_create_reply_t>::success (reply),
          std::move (application_reply), std::move (local_cause));
    }
    bool reply_actor_create (
      service_mailbox_reply_view_t request,
      const protocol::actor_create_reply_t &reply,
      std::optional<protocol::application_payload_t> application_reply = std::nullopt);
    bool reply_instance_spot_activation (
      service_mailbox_reply_view_t request,
      std::uint32_t terminal_result,
      std::uint32_t failure_code,
      std::optional<protocol::application_payload_t> application_reply = std::nullopt);
    bool reply_user_spot_close (service_mailbox_reply_view_t request,
                                const protocol::user_spot_close_reply_t &reply);
    task_t<bool> send_session_relocation_route (const std::vector<std::uint8_t> &target_routing_id,
                                                const protocol::session_relocation_route_t &route);
    task_t<bool> send_session_relocation_seal (const std::vector<std::uint8_t> &target_routing_id,
                                               const protocol::session_relocation_seal_t &seal);
    task_t<bool> request_session_relocation_seal (
      const std::vector<std::uint8_t> &target_routing_id,
      const protocol::session_relocation_seal_t &seal,
      std::chrono::milliseconds timeout,
      foundation::operation_registry_t::callback_t callback,
      foundation::operation_scope_t scope = foundation::operation_scope_t::request);
    task_t<bool>
    send_session_relocation_sealed (const std::vector<std::uint8_t> &target_routing_id,
                                    const protocol::session_relocation_sealed_t &sealed);
    task_t<bool> send_reply_relay_frames (const std::vector<std::uint8_t> &target_routing_id,
                                          const std::vector<std::vector<std::uint8_t>> &frames);
    task_t<bool> send_reply_relay (
      const std::vector<std::uint8_t> &target_routing_id,
      const protocol::reply_relay_t &relay,
      std::optional<protocol::application_payload_t> application_reply = std::nullopt);
    task_t<bool> send_reply_relay_ack (const std::vector<std::uint8_t> &target_routing_id,
                                       const protocol::reply_relay_ack_t &ack);
    task_t<bool> send_actor_left (std::vector<std::uint8_t> target_routing_id,
                                  std::vector<std::uint8_t> frame);
    task_t<bool> send_actor_destroy (protocol::actor_destroy_command_t command);
    task_t<bool> send_message_follow (const std::vector<std::uint8_t> &target_routing_id,
                                      const protocol::message_follow_notice_t &notice);
    task_t<bool> send_relocation_control (const std::vector<std::uint8_t> &target_routing_id,
                                          const protocol::relocation_control_t &control);
    task_t<zlink::submit_result_t>
    send_relocation_control_result (const std::vector<std::uint8_t> &target_routing_id,
                                    const protocol::relocation_control_t &control);
    task_t<relocation_prepare_response_t> request_relocation_prepare (
      const std::vector<std::uint8_t> &target_routing_id,
      const protocol::relocation_prepare_t &prepare,
      std::chrono::milliseconds timeout,
      foundation::operation_scope_t scope = foundation::operation_scope_t::request);
    task_t<std::function<bool ()>>
    prepare_relocation_ready_reply (service_mailbox_reply_view_t request,
                                    const protocol::relocation_ready_t &ready);
    bool reply_relocation_failed (service_mailbox_reply_view_t request,
                                  const protocol::relocation_failed_t &failure);
    // actorJoin(28): durable admission over the ROUTER port.
    // The durable sender preserves this correlation and the encoded request
    // across typed transient failures within one deadline. Missing reply
    // carries the operation terminal: unavailable, deadline_exceeded, or
    // protocol_error. The caller supplies the stable operation correlation.
    task_t<actor_join_wire_outcome_t>
    request_actor_join (const std::vector<std::uint8_t> &target_routing_id,
                        const protocol::actor_join_request_t &request,
                        const std::optional<protocol::application_payload_t> &payload,
                        std::chrono::milliseconds timeout);
    bool reply_actor_join (
      service_mailbox_reply_view_t request,
      const protocol::actor_join_result_t &join_result,
      const std::optional<protocol::actor_join_reply_spot_ref_t> &spot,
      std::uint64_t membership_epoch,
      std::uint32_t receive_chunk_limit_bytes,
      std::uint32_t terminal_result = protocol::pb::REQUEST_TERMINAL_RESULT_OK,
      std::uint32_t failure_code = protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
      std::optional<protocol::application_payload_t> application_reply = std::nullopt);
    task_t<raw_mesh_pump_result_t> pump_one (service_liveness_registry_t::clock_t::time_point now,
                                             bool accept_application_receive = true);
    /* One receive turn polls the ROUTER once: begin_receive_turn observes
     * readiness and applies a ready route snapshot (nullopt when the poll
     * failed), then receive_next reads one record per call until the ROUTER
     * reports none. pump_one is the single-record form of the same turn.
     * A turn that may not read pauses the peer deadlines; the liveness registry
     * keeps each pause until that peer's first read. */
    struct receive_turn_t
    {
        std::shared_ptr<detail::backend::raw_route_port_t> port;
        std::optional<zlink::poll_event_flag_t> readiness;
        std::exception_ptr poll_failure;
        explicit operator bool () const noexcept { return readiness.has_value (); }
        zlink::poll_event_flag_t operator* () const noexcept { return *readiness; }
    };
    receive_turn_t begin_receive_turn (std::optional<zlink::poll_event_flag_t> readiness = {},
                                       bool accept_application_receive = true,
                                       service_liveness_registry_t::clock_t::time_point now =
                                         service_liveness_registry_t::clock_t::now ());
    raw_mesh_pump_result_t receive_next (const receive_turn_t &turn,
                                         service_liveness_registry_t::clock_t::time_point now);
    /* Wait for ROUTER input or an already admitted mailbox/control record.
     * This is the blocking wake-up used by the host ingress loop; it avoids
     * turning an idle node into a timed polling loop. */
    std::optional<zlink::poll_event_flag_t>
    wait_for_activity (std::chrono::milliseconds timeout,
                       bool accept_application_receive = true) noexcept;
    std::optional<zlink::poll_event_flag_t>
    wait_for_hosted_activity (std::chrono::milliseconds timeout,
                              bool accept_application_receive = true) noexcept;
    // Distinct failure recorded when the last hosted wait failed in port->poll().
    std::exception_ptr take_receive_poll_failure () noexcept;
    template <bool Hosted>
    std::optional<zlink::poll_event_flag_t>
    wait_for_activity_impl (std::chrono::milliseconds timeout,
                            bool accept_application_receive) noexcept;
    std::uint64_t activity_sequence () const noexcept
    {
        return _activity_sequence.load (std::memory_order_acquire);
    }
    void signal_activity () noexcept;
    // Wake the receive role for its own task completion or supply.
    void wake_activity_waiter () noexcept;
    static std::string owner_key (const std::vector<std::uint8_t> &routing_id);
    std::size_t last_pump_bytes () const;
    // A rotation with no probe, timeout or admission retry due returns at once (spec 08
    // section 4.2); the liveness registry owns that decision.
    task_t<service_liveness_tick_t>
    tick_liveness (service_liveness_registry_t::clock_t::time_point now);
    // Sends one connection that rule 4 of Location runtime §5.1 waits for a probe with a new ID.
    // Its ACK comes back through probe_acknowledged with the same confirmation number.
    void confirm_peer (const std::vector<std::uint8_t> &node_routing_id,
                       std::span<const std::uint8_t> connection_id,
                       std::uint64_t confirmation,
                       service_liveness_registry_t::clock_t::time_point now);
    // Polls this ROUTER through its ingress poller and applies the Core
    // selected-route snapshot (see apply_route_snapshot). pump_one does the
    // same whenever POLLROUTE is ready; returns the number of RIDs whose
    // selected route changed.
    std::size_t observe_routes ();
    // Classifies a direct node target from local topology before submit. An
    // admitted peer is classified by its descriptor's object role; a peer this
    // node needs no RouteMesh connection to is an Object Client; a target in
    // neither set is unknown to the topology.
    enum class node_target_t
    {
        application,
        object_client,
        unknown
    };
    node_target_t classify_node_target (std::span<const std::uint8_t> target_routing_id) const;
    // Selected Core route generation and remote ADMIT readiness.
    std::pair<std::uint64_t, bool>
    peer_route (const std::vector<std::uint8_t> &rid,
                std::optional<std::uint64_t> lifecycle_generation = std::nullopt) const;

    friend struct raw_mesh_node_owner_test_access_t;

  private:
    std::shared_ptr<detail::backend::raw_route_port_t> lease_receive_port ();
    void store_receive_poll_failure (std::exception_ptr failure) noexcept;
    void connect_peer_intent_owned (const std::string &endpoint,
                                    std::optional<zlink::routing_id_t> expected,
                                    std::uint64_t expected_lifecycle_generation,
                                    std::string security_identity,
                                    bool automatic,
                                    std::vector<std::function<void ()>> &notifications);
    void disconnect_peer_intent_owned (const std::string &endpoint,
                                       const zlink::routing_id_t *expected_routing_id,
                                       bool automatic);
    static bool valid_expected_peer (const service_node_descriptor_t &descriptor);
    std::function<void ()> forget_peer_owned (const std::vector<std::uint8_t> &node_routing_id,
                                              const std::string &endpoint);
    bool connect_peer_owned (const std::string &endpoint,
                             std::optional<service_node_descriptor_t> expected_descriptor,
                             std::vector<std::function<void ()>> &notifications);
    bool disconnect_peer_owned (const std::vector<std::uint8_t> &expected_routing_id,
                                const std::string &endpoint,
                                std::vector<std::function<void ()>> &notifications);
    std::pair<std::uint64_t, bool>
    peer_route_on_lane (const std::vector<std::uint8_t> &rid,
                        std::optional<std::uint64_t> lifecycle_generation) const;
    bool connect_peer_endpoint_owned (const std::string &endpoint,
                                      std::optional<zlink::routing_id_t> expected,
                                      std::uint64_t expected_lifecycle_generation,
                                      std::string security_identity,
                                      bool automatic,
                                      std::vector<std::function<void ()>> &notifications);
    void disconnect_peer_endpoint_owned (const std::string &endpoint,
                                         std::vector<std::function<void ()>> &notifications);
    bool disconnect_peer_endpoint_owned (const std::vector<std::uint8_t> &expected_routing_id,
                                         const std::string &endpoint,
                                         std::vector<std::function<void ()>> &notifications);
    std::exception_ptr
    deliver_topology_notifications (std::vector<std::function<void ()>> &notifications,
                                    std::exception_ptr failure = {}) noexcept;
    task_t<service_liveness_tick_t>
    tick_due_liveness (service_liveness_registry_t::clock_t::time_point now);
    static foundation::call_id_t operation_id (std::uint64_t lifecycle_generation,
                                               std::uint64_t correlation);
    std::uint64_t
    take_reply_route_id_locked (std::optional<std::uint64_t> requested = std::nullopt);
    std::optional<std::uint64_t> next_operation_sequence_on_lane ();
    std::uint64_t take_operation_sequence_locked ();
    enum class send_start_state_t
    {
        started,
        terminated
    };
    struct send_start_result_t
    {
        send_start_state_t state;
        std::optional<result_t<zlink::submit_result_t>> immediate_result;
        std::shared_ptr<task_t<zlink::submit_result_t>> pending_completion;
    };
    struct send_completion_state_t;
    send_start_result_t start_send (std::span<const std::uint8_t> target_routing_id,
                                    std::span<zlink::message_t> parts,
                                    bool needs_public_completion,
                                    detail::backend::raw_send_stage_trace_t trace = {});
    send_start_result_t
    start_send_on_lane (std::span<const std::uint8_t> target_routing_id,
                        std::span<zlink::message_t> parts,
                        bool needs_public_completion,
                        detail::backend::raw_send_stage_trace_t trace,
                        std::shared_ptr<detail::backend::raw_send_receipt_t> receipt = {});
    task_t<zlink::submit_result_t>
    submit_owned_send_result (std::span<const std::uint8_t> target_routing_id,
                              std::span<zlink::message_t> parts,
                              detail::backend::raw_send_stage_trace_t trace);
    using application_send_header_t =
      std::function<zlink::message_t (const protocol::application_payload_t &, std::size_t)>;
    task_t<zlink::submit_result_t>
    send_with_header_result (std::span<const std::uint8_t> target_routing_id,
                             application_send_header_t header,
                             protocol::application_payload_t payload,
                             detail::backend::raw_send_stage_trace_t trace = {},
                             bool target_claimed = false,
                             std::uint64_t target_lifecycle_generation = 0);
    task_t<bool> send_header_only (const std::vector<std::uint8_t> &target_routing_id,
                                   std::vector<std::uint8_t> header);
    task_t<bool> send_control (std::vector<std::uint8_t> target_routing_id,
                               detail::backend::raw_message_t parts);
    task_t<bool> send_control_parts (std::vector<std::uint8_t> target_routing_id,
                                     std::vector<zlink::message_t> parts);
    task_t<zlink::submit_result_t>
    send_control_parts_result (std::vector<std::uint8_t> target_routing_id,
                               std::vector<zlink::message_t> parts);
    raw_mesh_pump_result_t admit_control (const service_node_descriptor_t &local,
                                          const service_node_descriptor_t &actual_source,
                                          service_mailbox_record_t record);
    send_start_state_t submit_header_only (const std::vector<std::uint8_t> &target_routing_id,
                                           std::vector<std::uint8_t> header);
    send_start_state_t
    submit_header_only_on_lane (const std::vector<std::uint8_t> &target_routing_id,
                                std::vector<std::uint8_t> header);
    void send_descriptor_update_on_lane (const service_node_descriptor_t &descriptor,
                                         const std::vector<admitted_peer_t> &peers);
    service_topology_registry_t::peer_observer_t
    observe_request_peer (const std::vector<std::uint8_t> &target_routing_id) const;
    service_topology_registry_t::peer_observer_t
    observe_request_peer_on_lane (const std::vector<std::uint8_t> &target_routing_id) const;
    struct bound_session_request_info_t
    {
        std::string actor_id;
        std::uint64_t object_generation = 0;
        std::uint64_t binding_generation = 0;
        std::uint64_t session_sequence = 0;
        std::shared_ptr<detail::stream_reply_submission_t> reply_submission;
        bool forwarded = false;
        std::optional<foundation::call_id_t> wire_operation;
    };
    struct pending_bound_session_request_t
    {
        std::shared_ptr<foundation::operation_registry_t> operations;
        foundation::call_id_t operation;
        std::uint64_t correlation = 0;
        std::string actor_id;
        std::uint64_t object_generation = 0;
        std::uint64_t binding_generation = 0;
        std::uint64_t session_sequence = 0;
        physical_receiver_t receiver;
        std::shared_ptr<detail::stream_reply_submission_t> reply_submission;
    };
    bool deliver_bound_session_reply (pending_bound_session_request_t pending,
                                      foundation::operation_terminal_t terminal,
                                      foundation::completion_payload_t payload,
                                      std::optional<foundation::operation_terminal_t> metric = {},
                                      std::shared_ptr<void> pre_reserved_ticket = nullptr);
    task_t<bool> request_with_header (
      std::span<const std::uint8_t> target_routing_id,
      const std::function<zlink::message_t (std::uint64_t, std::size_t)> &header,
      protocol::service_command_t request_command,
      const protocol::application_payload_t &application_payload,
      foundation::operation_registry_t::clock_t::time_point deadline,
      foundation::operation_registry_t::callback_t &&callback,
      std::optional<std::uint64_t> correlation = std::nullopt,
      bool target_claimed = false,
      mesh_request_metric_t request_metric = {},
      std::optional<foundation::operation_registry_t::request_identity_t> request = {},
      std::shared_ptr<task_completion_source_t<void>> admitted = {},
      physical_receiver_t receiver = {},
      std::uint64_t target_lifecycle_generation = 0,
      std::shared_ptr<foundation::operation_registry_t> registered = {},
      std::optional<foundation::call_id_t> registered_operation = {},
      foundation::operation_scope_t scope = foundation::operation_scope_t::request,
      std::optional<bound_session_request_info_t> bound_session = {});
    std::shared_ptr<task_completion_source_t<void>> start_request_with_header (
      std::span<const std::uint8_t> target_routing_id,
      const std::function<zlink::message_t (std::uint64_t, std::size_t)> &header,
      protocol::service_command_t request_command,
      const protocol::application_payload_t &application_payload,
      foundation::operation_registry_t::clock_t::time_point deadline,
      foundation::operation_registry_t::callback_t &&callback,
      std::optional<std::uint64_t> correlation = std::nullopt,
      bool target_claimed = false,
      mesh_request_metric_t request_metric = {},
      std::optional<foundation::operation_registry_t::request_identity_t> request = {},
      std::shared_ptr<task_completion_source_t<void>> admitted = {},
      physical_receiver_t receiver = {},
      std::uint64_t target_lifecycle_generation = 0,
      std::shared_ptr<foundation::operation_registry_t> registered = {},
      std::optional<foundation::call_id_t> registered_operation = {},
      foundation::operation_scope_t scope = foundation::operation_scope_t::request,
      std::optional<bound_session_request_info_t> bound_session = {});
    task_t<bool> request_infrastructure (
      const std::vector<std::uint8_t> &target_routing_id,
      const std::function<std::vector<std::uint8_t> (std::uint64_t)> &header,
      const std::function<protocol::operation_reply_t (std::vector<zlink::message_t>,
                                                       std::uint64_t)> &decode_reply,
      foundation::operation_registry_t::clock_t::time_point deadline,
      foundation::operation_registry_t::callback_t callback,
      std::uint64_t target_lifecycle_generation = 0,
      infrastructure_submit_t submit = {},
      std::optional<std::vector<std::uint8_t>> payload_frame = std::nullopt);
    static void observe_request (std::shared_ptr<foundation::operation_registry_t> operations,
                                 foundation::call_id_t operation,
                                 std::uint64_t correlation,
                                 result_t<detail::backend::raw_request_completion_t> settled,
                                 protocol::service_command_t request_command,
                                 physical_receiver_t receiver = {},
                                 bool expect_bound_session_reply = false,
                                 bool forwarded_bound_session = false);
    void trace_admission_phase (const std::vector<std::uint8_t> &node_routing_id,
                                std::uint64_t lifecycle_generation,
                                protocol::service_command_t command,
                                peer_admission_result_t result);
    // The one route observer of this ROUTER (Core ROUTER §10.1): reads the
    // selected-route snapshot, ends admission of every route that ended or
    // was replaced and starts the handshake on every new route.
    std::size_t apply_route_snapshot (zlink::poll_event_flag_t readiness);
    bool route_needs_hello_on_lane (const std::vector<std::uint8_t> &rid,
                                    std::uint64_t generation) const;
    void refresh_admission_due_on_lane ();
    void submit_pending_hellos_on_lane ();
    // The one admission of a HELLO, ADMIT or UPDATE received on a selected route.
    raw_mesh_pump_result_t
    dispatch_admission_record (const std::vector<std::uint8_t> &source_routing_id,
                               std::uint64_t route_generation,
                               std::uint64_t read,
                               protocol::service_command_t kind,
                               std::optional<service_node_descriptor_t> descriptor,
                               service_liveness_registry_t::clock_t::time_point now);
    bool route_current_locked (const std::vector<std::uint8_t> &node_routing_id,
                               std::uint64_t route_generation) const;
    void
    end_peer_operations_if_disconnected_locked (const std::vector<std::uint8_t> &node_routing_id);
    bool reply_infrastructure (service_mailbox_reply_view_t request,
                               std::vector<std::uint8_t> header);
    raw_mesh_pump_result_t enqueue_received (service_mailbox_record_t record,
                                             raw_mesh_pump_result_t accepted_result);
    raw_mesh_node_options_t _options;

    mutable runtime::state_lane_t _lane;
    // These gates serialize native socket and lifecycle work whose critical
    // section extends beyond a state turn (discovery 7).  Mutable owner state
    // itself is admitted through _lane.
    mutable std::mutex _lifecycle_mutex;
    std::shared_ptr<std::mutex> _socket_mutex = std::make_shared<std::mutex> ();
    // True only while this owner created the Core context and has not ended it.
    bool _owns_context;
    std::shared_ptr<zlink::context_t> _context;
    std::unique_ptr<zlink::router_socket_t> _router;
    application_job_queue_t::receive_flow_registration_t _receive_flow_registration;
    std::unique_ptr<zlink::poller_t> _ingress_poller;
    std::shared_ptr<detail::backend::raw_route_port_t> _port;
    std::exception_ptr _receive_poll_failure;
    std::atomic<std::uint64_t> _activity_sequence{0};
    service_liveness_registry_t _liveness;
    service_topology_registry_t _topology;
    service_mailbox_t _mailbox;
    std::shared_ptr<mesh_request_metrics_t> _request_metrics;
    struct peer_metric_registration_t
    {
        raw_mesh_node_owner_t *owner = nullptr;
        std::size_t index = 0;
        opentelemetry::nostd::shared_ptr<opentelemetry::metrics::ObservableInstrument> instrument;
    };
    std::array<peer_metric_registration_t, 4> _peer_metrics;
    static void publish_peer_metrics (opentelemetry::metrics::ObserverResult result, void *state);
    std::atomic_size_t _last_pump_bytes{0};
    std::shared_ptr<foundation::operation_registry_t> _operations;
    struct remote_request_index_t;
    std::shared_ptr<remote_request_index_t> _remote_requests;
    std::optional<pending_bound_session_request_t>
    remote_request (foundation::call_id_t wire_id,
                    bool take,
                    const protocol::bound_session_reply_t *reply = nullptr) const;
    std::shared_ptr<std::mutex> _local_hop_bound_session_requests_mutex =
      std::make_shared<std::mutex> ();
    std::shared_ptr<
      std::map<std::pair<std::uint64_t, std::uint64_t>, pending_bound_session_request_t>>
      _local_hop_bound_session_requests = std::make_shared<
        std::map<std::pair<std::uint64_t, std::uint64_t>, pending_bound_session_request_t>> ();
    // Published callbacks live until node destruction. The host gate detaches sessions on stop.
    std::mutex _order_registration_mutex;
    std::vector<std::unique_ptr<const bound_session_outbound_order_t>> _order_registrations;
    std::atomic<const bound_session_outbound_order_t *> _bound_session_outbound_order{nullptr};
    operation_owner_resolver_t _operation_owner_resolver = [this] (auto operation,
                                                                   auto reply_route_id) {
        return local_operation_owner (operation, reply_route_id);
    };
    peer_reconcile_t _peer_reconcile;
    live_location_reader_t *_request_sources = nullptr;
    std::function<std::shared_ptr<const location_owner_token_t> ()> _local_request_lease;
    std::optional<foundation::operation_registry_t::request_identity_t>
    request_identity (std::optional<protocol::wire_operation_id_t> operation) const;
    struct selected_route_t
    {
        std::uint64_t generation;
        // The admission exchange retains its first HELLO until ADMIT or route end.
        std::optional<service_node_descriptor_t> hello;
        std::shared_ptr<detail::backend::raw_send_receipt_t> hello_receipt{};
    };
    std::map<std::vector<std::uint8_t>, selected_route_t, raw_mesh_byte_vector_less_t> _routes;
    std::map<std::string,
             std::optional<std::tuple<std::vector<std::uint8_t>, std::string, std::uint64_t>>>
      _outbound_endpoints;
    std::map<std::string, std::uint64_t> _peer_connection_intents;
    std::map<std::string, std::string> _peer_endpoints;
    std::uint64_t _next_reply_route_id = 1;
    std::atomic_bool _linger_disabled{false};
    bool _closed = false;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    std::function<void (zlink::router_socket_t &)> _before_router_close;
    std::function<std::shared_ptr<task_t<zlink::submit_result_t>> (std::span<const std::uint8_t>)>
      _hello_submit_probe;
    std::atomic_size_t _peer_disconnect_calls{0};
#endif
};

} // namespace zlink::framework::runtime::mesh
