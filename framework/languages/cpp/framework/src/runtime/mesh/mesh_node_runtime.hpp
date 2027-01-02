/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/configuration/mesh_node.hpp>
#include <runtime/locations/location_repository.hpp>

#include "runtime/actors/bound_session_relay_source.hpp"
#include "runtime/channels/route_handler_registry.hpp"
#include "runtime/configuration/request_defaults.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"
#include "runtime/operations/exactly_once_table.hpp"
#include "runtime/stateful/public_host_runtime.hpp"

#include <zlink/Contracts/Sockets/stream_socket.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <variant>

namespace zlink::framework
{
class zlink_builder_t;
}

namespace zlink::framework::runtime
{
class peer_owner_tracker_t;
}

namespace zlink::framework::detail
{
framework_error_kind_t classify_remote_actor_join_target_failure (
  const std::optional<runtime::protocol::pb::FrameworkErrorCode> &failure_code) noexcept;

class activation_admission_t;
class delay_owner_t;
class spot_node_builder_state_t;

std::string canonical_actor_join_handoff_id (const std::vector<std::uint8_t> &source_actor_node_rid,
                                             std::string_view actor_id,
                                             std::uint64_t actor_generation,
                                             std::uint64_t source_actor_node_generation,
                                             std::uint64_t correlation);

// The payload of an actorJoin command, for a User Spot and an Entry Spot alike. `content_type` is
// empty when there is no request or its codec is unknown.
std::optional<runtime::protocol::application_payload_t>
canonical_actor_join_application_payload (const std::string &content_type,
                                          const zlink::message_t &request);

std::vector<std::uint8_t> unwrap_canonical_actor_join_application_reply (
  const runtime::protocol::application_payload_t &payload);

inline result_t<runtime::stateful::object_ref_t>
make_local_application_actor_session_ref (const runtime::stateful::object_ref_t &materialized,
                                          const actor_ref_t &actor,
                                          const runtime::spot_address_t &route)
{
    if (materialized.kind != runtime::stateful::object_kind_t::actor
        || materialized.key != actor.actor_id ().value ()
        || materialized.object_generation != actor.object_generation ()
        || route.object_generation != actor.object_generation ()
        || route.authority_owner_generation == 0 || route.mesh_name.empty ()
        || route.node_generation == 0 || route.owner.lease_generation <= 0) {
        return result_t<runtime::stateful::object_ref_t>::failure (
          framework_error_kind_t::unavailable,
          "Local Actor materialization does not match its Location route");
    }
    return result_t<runtime::stateful::object_ref_t>::success (runtime::stateful::object_ref_t{
      runtime::stateful::object_kind_t::actor, std::string (actor.actor_id ().value ()),
      actor.object_generation (), route.authority_owner_generation, route.mesh_name,
      route.node_rid.to_string ()});
}

namespace host = zlink::framework::runtime::host;

struct framework_options_state_t;
struct handler_group_options_state_t;

struct mesh_channel_registration_t
{
    int weight = 100;
    std::string handler_group;
    bool role_selected = false;
    bool server = false;
};

struct mesh_node_builder_state_t
{
    explicit mesh_node_builder_state_t (std::string name);

    runtime::state_lane_t lane;
    const std::string mesh_name;
    std::string listen_endpoint;
    std::optional<std::uint16_t> listen_port;
    std::string bind_host = "127.0.0.1";
    std::optional<std::string> bind_host_override;
    std::optional<std::string> advertise_host;
    std::optional<std::string> advertise_host_override;
    std::weak_ptr<framework_options_state_t> framework_options;
    std::shared_ptr<zlink::context_t> core_context;
    std::shared_ptr<runtime::application_job_queue_t> application_jobs;
    std::shared_ptr<handler_group_options_state_t> handler_groups;
    std::optional<zlink::routing_id_t> routing_id;
    std::optional<std::string> automatic_routing_id_prefix;
    object_role_t object_role = object_role_t::none;
    bool has_node_direct_handler = false;
    int placement_weight = 100;
    std::int32_t actor_limit = 0;
    std::int32_t spot_limit = 0;
    std::chrono::milliseconds instance_spot_idle_timeout{0};
    std::map<std::string, mesh_channel_registration_t> channels;
    std::function<void (const std::string &)> channel_name_observer;
    route_handler_registry_t handlers;
    std::vector<mesh_peer_connection_t> peer_connections;
    std::function<void (const mesh_peer_connection_t &)> runtime_peer_connect;
    std::function<void (const mesh_peer_connection_t &)> runtime_peer_disconnect;
    mesh_node_socket_config_t socket;
    std::chrono::milliseconds default_request_timeout{
      runtime::configuration::default_request_timeout};
    zlink::auto_hwm_profile auto_hwm_profile = zlink::auto_hwm_profile::balanced;
    std::atomic<std::uint64_t> next_join_completion_operation{1};
    std::shared_ptr<spot_node_builder_state_t> spot_state;
    spot_node_builder_t spot_builder;
};

struct bound_session_relocation_route_t
{
    zlink::routing_id_t session_owner_node;
    std::uint64_t session_owner_node_generation = 0;
    location_owner_token_t session_owner;
    zlink::routing_id_t session;
    std::uint64_t binding_generation = 0;
};

class mesh_node_runtime_t
{
  public:
    using message_follow_subscription_id_t = std::uint64_t;

    using operation_completion_t = host::operation_completion_t;
    using actor_join_completion_t = std::function<void (result_t<actor_join_reply_t>)>;
    explicit mesh_node_runtime_t (std::shared_ptr<mesh_node_builder_state_t> state);
    ~mesh_node_runtime_t ();

    mesh_node_runtime_t (const mesh_node_runtime_t &) = delete;
    mesh_node_runtime_t &operator= (const mesh_node_runtime_t &) = delete;

    [[nodiscard]] task_t<void>
    start (host::public_host_runtime_t::relocation_gate_t relocation_gate = {},
           host::public_host_runtime_t::native_spot_target_t native_spot_target = {},
           runtime::mesh::service_mailbox_t::application_dispatch_t relocation_resume = {});
    static void request_stop (const std::shared_ptr<mesh_node_runtime_t> &node);
    void cancel_unsent_operations (std::chrono::steady_clock::time_point deadline =
                                     std::chrono::steady_clock::time_point::min ()) noexcept;
    void disable_shutdown_linger () noexcept;
    void
    stop (std::optional<std::chrono::steady_clock::time_point> shutdown_deadline = std::nullopt);
    void cancel_pending_dispatch_waits () noexcept;
    void signal_dispatch_activity ();
    void bind_serializers (serializer_registry_t &serializers) noexcept;
    void bind_delay_owner (delay_owner_t &owner) noexcept { _delay_owner = &owner; }
    void bind_descriptor_publisher (
      std::function<void (const std::map<std::string, int> &, int, std::uint64_t)> publisher);
    void configure_user_spot_operations (std::shared_ptr<location_repository_t> store,
                                         host::user_spot_materializer_t materializer,
                                         host::user_spot_closer_t closer = {});
    void configure_spot_route_fence_resolver (
      host::spot_route_fence_resolver_t resolver,
      std::chrono::milliseconds owner_lease_fencing_margin =
        zlink::framework::detail::default_owner_lease_fencing_margin (),
      std::chrono::milliseconds session_relocation_seal_timeout =
        zlink::framework::detail::default_session_relocation_seal_timeout);
    void configure_actor_route_resolver (
      std::function<task_t<std::optional<runtime::spot_address_t>> (actor_ref_t)> resolver,
      std::function<void (const runtime::protocol::actor_route_fence_t &)> invalidator = {});
    void configure_actor_create_operations (host::actor_create_operation_target_t target);
    void configure_instance_spot_operations (
      std::shared_ptr<location_repository_t> store,
      std::function<std::optional<location_owner_token_t> ()> owner,
      host::instance_spot_activation_materializer_t materializer);
    void configure_relocation_runtime (
      std::shared_ptr<runtime::stateful::authority_relocation_port_t> authority,
      std::shared_ptr<runtime::stateful::aggregate_authority_port_t> aggregate_authority = {},
      runtime::stateful::relocation_limits_t relocation_limits = {});
    task_t<runtime::stateful::relocation_result_t>
    relocate_application_actor (const actor_ref_t &actor,
                                const mesh_node_descriptor_t &target,
                                const authority_snapshot_t &authority,
                                std::chrono::steady_clock::time_point restore_deadline);
    task_t<result_t<bool>> destroy_application_actor (actor_ref_t actor,
                                                      std::string expected_store_version,
                                                      bool authority_closing);
    task_t<runtime::stateful::aggregate_relocation_result_t>
    relocate_application_unit (std::vector<runtime::stateful::object_ref_t> sources,
                               std::vector<std::string> stable_types,
                               const mesh_node_descriptor_t &target,
                               const std::vector<authority_snapshot_t> &authorities,
                               std::chrono::steady_clock::time_point restore_deadline);
    void configure_session_route_owner (
      std::function<std::optional<location_owner_token_t> ()> owner_resolver);
    /** Session-Actor binding §4: this host's descriptor owner token, absent
     *  while the host has none. */
    std::optional<location_owner_token_t> session_route_owner () const;
    void configure_bound_session_relocation_resolver (
      std::function<task_t<std::optional<bound_session_relocation_route_t>> (
        const runtime::stateful::object_ref_t &)> resolver);
    using stateful_dispatch_configuration_t =
      std::variant<runtime::stateful::accepted_record_authority_resolver_t,
                   std::function<std::shared_ptr<const location_owner_token_t> ()>>;
    void configure_operation_owner_resolver (
      runtime::mesh::raw_mesh_node_owner_t::operation_owner_resolver_t resolver);
    std::optional<runtime::mesh::raw_mesh_node_owner_t::operation_owner_t>
    local_operation_owner (runtime::foundation::call_id_t operation,
                           std::uint64_t reply_route_id) const;
    void configure_stateful_dispatch (stateful_dispatch_configuration_t configuration,
                                      runtime::live_location_reader_t *sources = nullptr);
    void configure_bound_session_operations (host::bound_session_operations_t operations);
    void configure_late_session_route_update (
      std::function<void (const runtime::protocol::session_relocation_route_t &)> reporter);
    message_follow_subscription_id_t subscribe_message_follow_invalidation (
      std::function<void (const runtime::protocol::message_follow_notice_t &)> handler);
    void unsubscribe_message_follow_invalidation (
      message_follow_subscription_id_t subscription_id) noexcept;
    task_t<bool> activate_instance_spot_remote (
      const zlink::routing_id_t &target_node,
      zlink::framework::runtime::protocol::instance_spot_activation_header_t request,
      std::optional<std::map<std::string, std::string>> metadata,
      zlink::framework::runtime::protocol::application_payload_t application_payload,
      std::chrono::milliseconds timeout,
      host::instance_spot_activation_completion_t completion);
    task_t<bool> send_instance_spot_activation_remote (
      const zlink::routing_id_t &target_node,
      zlink::framework::runtime::protocol::instance_spot_activation_header_t request,
      std::optional<std::map<std::string, std::string>> metadata,
      zlink::framework::runtime::protocol::application_payload_t application_payload);
    void configure_peer_reconcile (std::function<void (const std::vector<std::uint8_t> &)> request);
    void connect_peer (const zlink::routing_id_t &expected_routing_id,
                       const std::string &endpoint,
                       std::uint64_t expected_lifecycle_generation = 0,
                       std::string security_identity = "default",
                       bool automatic = false);
    void connect_peer (const std::string &endpoint, std::string security_identity = "default");
    void expect_peer (const zlink::routing_id_t &expected_routing_id,
                      const std::string &endpoint,
                      std::uint64_t expected_lifecycle_generation,
                      std::string security_identity);
    void forget_peer (const zlink::routing_id_t &expected_routing_id, const std::string &endpoint);
    void disconnect_peer (const std::string &endpoint) noexcept;
    void disconnect_peer (const zlink::routing_id_t &expected_routing_id,
                          const std::string &endpoint,
                          bool automatic = false);

    task_t<zlink::submit_result_t> send_to_node (const zlink::routing_id_t &target,
                                                 const std::vector<zlink::message_t> &parts,
                                                 std::vector<std::uint8_t> metadata = {});
    task_t<zlink::submit_result_t> send_to_node (const zlink::routing_id_t &target,
                                                 std::vector<zlink::message_t> &&parts,
                                                 std::vector<std::uint8_t> metadata = {});
    task_t<zlink::submit_result_t>
    send_to_node (const zlink::routing_id_t &target,
                  const std::vector<zlink::message_t> &parts,
                  const std::map<std::string, std::string> &metadata);
    task_t<void> register_actor_request (host::pending_operation_t &operation,
                                         std::chrono::milliseconds timeout);
    void prepare_actor_request_reply (
      host::pending_operation_t &operation,
      request_receiver_t<result_t<runtime::messaging::message_parts_t>> receiver);
    void compose_node_request_reply (
      host::pending_operation_t operation,
      task_t<zlink::submit_result_t> submission,
      request_receiver_t<result_t<runtime::messaging::message_parts_t>> receiver);
    void
    request_node_reply (const zlink::routing_id_t &target,
                        runtime::messaging::message_parts_t parts,
                        std::chrono::milliseconds timeout,
                        request_receiver_t<result_t<runtime::messaging::message_parts_t>> receiver);
    task_t<zlink::submit_result_t> request_to_node (const zlink::routing_id_t &target,
                                                    std::vector<zlink::message_t> parts,
                                                    host::pending_operation_t &operation_id,
                                                    std::chrono::milliseconds timeout,
                                                    std::vector<std::uint8_t> metadata = {});
    task_t<zlink::submit_result_t>
    request_to_node (const zlink::routing_id_t &target,
                     const std::vector<zlink::message_t> &parts,
                     host::pending_operation_t &operation_id,
                     std::chrono::milliseconds timeout,
                     const std::map<std::string, std::string> &metadata);
    task_t<zlink::submit_result_t> send_to_channel (const std::string &channel_name,
                                                    const std::vector<zlink::message_t> &parts,
                                                    std::vector<std::uint8_t> metadata = {});
    task_t<zlink::submit_result_t>
    send_to_channel (const std::string &channel_name,
                     const std::vector<zlink::message_t> &parts,
                     const std::map<std::string, std::string> &metadata);
    task_t<zlink::submit_result_t> request_to_channel (const std::string &channel_name,
                                                       const std::vector<zlink::message_t> &parts,
                                                       host::pending_operation_t &operation_id,
                                                       std::chrono::milliseconds timeout,
                                                       std::vector<std::uint8_t> metadata = {});
    task_t<zlink::submit_result_t>
    request_to_channel (const std::string &channel_name,
                        const std::vector<zlink::message_t> &parts,
                        host::pending_operation_t &operation_id,
                        std::chrono::milliseconds timeout,
                        const std::map<std::string, std::string> &metadata);
    task_t<host::spot_handle_t> get_or_create_spot_async (std::string spot_id);
    task_t<zlink::submit_result_t> send_to_spot (const std::string &source_spot_id,
                                                 const zlink::routing_id_t &target_node_rid,
                                                 const std::string &target_spot_id,
                                                 detail::spot_route_version_t target_version,
                                                 const std::vector<zlink::message_t> &parts,
                                                 std::vector<std::uint8_t> metadata = {});
    task_t<zlink::submit_result_t> request_to_spot (const std::string &source_spot_id,
                                                    const zlink::routing_id_t &target_node_rid,
                                                    const std::string &target_spot_id,
                                                    detail::spot_route_version_t target_version,
                                                    const std::vector<zlink::message_t> &parts,
                                                    host::pending_operation_t &operation_id,
                                                    std::chrono::milliseconds timeout,
                                                    std::vector<std::uint8_t> metadata = {});
    host::actor_handle_t create_actor (std::string actor_type,
                                       std::string actor_id,
                                       const std::vector<zlink::message_t> &creation_parts = {},
                                       std::chrono::milliseconds timeout = {});
    task_t<zlink::submit_result_t>
    send_to_actor (const actor_ref_t &target,
                   const std::vector<zlink::message_t> &parts,
                   std::vector<std::uint8_t> metadata = {},
                   std::uint64_t authority_owner_generation = 0,
                   std::uint64_t owner_lease_generation = 0,
                   std::optional<runtime::protocol::actor_message_header_t::bound_session_source_t>
                     bound_session_source = std::nullopt,
                   std::uint64_t node_generation = 0);
    task_t<zlink::submit_result_t> request_to_actor (
      const actor_ref_t &target,
      const std::vector<zlink::message_t> &parts,
      host::pending_operation_t &operation_id,
      std::chrono::milliseconds timeout,
      std::vector<std::uint8_t> metadata = {},
      std::uint64_t authority_owner_generation = 0,
      std::uint64_t owner_lease_generation = 0,
      std::optional<runtime::protocol::actor_message_header_t::bound_session_source_t>
        bound_session_source = std::nullopt,
      std::uint64_t node_generation = 0,
      runtime::foundation::operation_scope_t scope =
        runtime::foundation::operation_scope_t::request,
      std::shared_ptr<detail::stream_reply_submission_t> stream_reply_submission = {},
      bool omit_wire_deadline = false);
    zlink::context_t &native_context ();
    std::shared_ptr<host::public_host_runtime_t> pin_creation_node () const;
    host::public_host_runtime_t &native_node ();
    result_t<actor_ref_t>
    create_application_actor (std::string actor_type,
                              std::string actor_id,
                              const std::optional<zlink::message_t> &creation_payload,
                              std::chrono::milliseconds timeout);
    task_t<actor_ref_t>
    create_application_actor_async (std::string actor_type,
                                    std::string actor_id,
                                    std::uint64_t object_generation,
                                    std::uint64_t authority_owner_generation,
                                    std::shared_ptr<host::public_host_runtime_t> owner = {});
    task_t<actor_join_reply_t> fail_actor_join_start (
      actor_ref_t actor, std::chrono::steady_clock::time_point deadline, std::exception_ptr error);
    task_t<actor_join_reply_t> join_application_actor_to_entry_spot (
      actor_ref_t actor,
      mesh_node_descriptor_t target,
      zlink::message_t request,
      std::string content_type,
      std::chrono::steady_clock::time_point deadline,
      bool completion_requested,
      std::optional<zlink::routing_id_t> bound_session_node_rid = {},
      std::optional<zlink::routing_id_t> bound_session_rid = {});
    task_t<result_t<void>> submit_application_actor_entry_spot_join (
      actor_ref_t actor,
      node_rid_t target_node,
      zlink::message_t request,
      std::chrono::steady_clock::time_point deadline,
      host::pending_operation_t &operation,
      actor_join_completion_t completion,
      std::string content_type = {},
      std::shared_ptr<host::public_host_runtime_t> owner = {});

    void settle_application_actor_creation (const actor_ref_t &actor, bool ready);

    task_t<actor_join_reply_t> join_application_actor_to_spot (
      actor_ref_t actor,
      spot_id_t target_spot,
      std::shared_ptr<runtime::spot_address_resolver_t> resolver,
      const zlink::message_t &request,
      std::chrono::steady_clock::time_point deadline,
      std::optional<zlink::routing_id_t> bound_session_node_rid = std::nullopt,
      std::optional<zlink::routing_id_t> bound_session_rid = std::nullopt,
      std::string application_content_type = {});
    result_t<std::shared_ptr<deferred_barrier_t>>
    reserve_application_actor_join_barrier (const actor_ref_t &actor);
    request_task_t<std::optional<zlink::message_t>> relay_application_actor (
      const actor_ref_t &actor,
      const stream_header_t &header,
      const zlink::message_t &payload,
      std::chrono::milliseconds timeout,
      bool await_remote_admission = false,
      std::optional<bound_session_relay_source_t> bound_session_source = std::nullopt,
      runtime::protocol::actor_route_fence_t stale_route = {},
      runtime::foundation::operation_scope_t scope =
        runtime::foundation::operation_scope_t::request);
    request_task_t<std::optional<zlink::message_t>>
    relay_application_actor (const actor_ref_t &actor,
                             const runtime::messaging::envelope_header_t &header,
                             const zlink::message_t &payload,
                             std::chrono::milliseconds timeout);
    request_task_t<std::optional<zlink::message_t>> relay_application_actor (
      actor_ref_t actor,
      runtime::messaging::envelope_header_t header,
      zlink::message_t payload,
      std::chrono::milliseconds timeout,
      zlink::routing_id_t source_node,
      runtime::protocol::actor_route_fence_t stale_route,
      std::uint8_t hop_count,
      runtime::protocol::wire_operation_id_t operation,
      std::uint64_t reply_route_id,
      bool await_remote_admission = false,
      std::optional<bound_session_relay_source_t> bound_session_source = std::nullopt,
      runtime::foundation::operation_scope_t scope =
        runtime::foundation::operation_scope_t::request);
    request_task_t<runtime::protocol::stream_bind_reply_tail_t>
    bind_application_actor_session (const actor_ref_t &actor,
                                    const zlink::routing_id_t &session_rid,
                                    std::uint64_t binding_generation,
                                    const runtime::spot_address_t &actor_route,
                                    std::chrono::milliseconds timeout);
    /* Coroutine: parameters are taken by value because the caller's frame can
     * unwind before the first resume (arguments must survive suspension). */
    task_t<void> retire_application_actor_session (runtime::stateful::stream_binding_t binding,
                                                   zlink::routing_id_t session_rid,
                                                   std::chrono::milliseconds timeout);

    task_t<void> notify_application_actor_disconnected (const actor_ref_t &actor,
                                                        runtime::stateful::stream_binding_t binding,
                                                        std::chrono::milliseconds timeout,
                                                        bool accept_only = false);
    result_t<operation_completion_t>
    wait_for_completion (const host::pending_operation_t &operation,
                         std::chrono::milliseconds timeout,
                         std::optional<zlink::routing_id_t> target = std::nullopt);
    task_t<operation_completion_t> await_completion (const host::pending_operation_t &operation);
    void observe_request_failure (const host::pending_operation_t &operation,
                                  const std::shared_ptr<task_completion_source_t<void>> &admitted,
                                  std::string_view operation_name);
    // The reply projection keeps operation_name until the reply completes, so it must
    // name a string with static storage duration (callers pass literals).
    task_t<result_t<runtime::messaging::message_parts_t>>
    await_request_reply (const host::pending_operation_t &operation,
                         std::string_view operation_name);

    // The coroutine owns both callbacks; a caller may discard the task.
    task_t<std::size_t>
    dispatch_ready (runtime::mesh::service_mailbox_t::application_dispatch_t dispatch,
                    bool accept_application_receive = true,
                    std::function<bool ()> next_application_receive = {},
                    std::optional<zlink::poll_event_flag_t> readiness = {});
    task_t<std::size_t>
    dispatch_hosted_ready (runtime::mesh::service_mailbox_t::application_dispatch_t dispatch,
                           bool accept_application_receive = true,
                           std::function<bool ()> next_application_receive = {},
                           std::optional<zlink::poll_event_flag_t> readiness = {});
    host::node_status_t status () const;
    task_t<std::tuple<std::vector<std::string>, std::int32_t, std::int32_t>>
    monitoring_configuration_async () const;
    task_t<std::pair<std::size_t, std::size_t>> monitoring_counts_async () const;
    void dispatch_message_follow (const runtime::protocol::message_follow_notice_t &notice);
    /* Admitted RouteMesh membership size. Vertical and E2E checks wait on this
     * instead of reaching into the transport topology. */
    std::size_t admitted_peer_count () const;
    bool retains_admission (const zlink::routing_id_t &rid, std::uint64_t generation) const;
    void retire_ended_admission (const zlink::routing_id_t &rid, std::uint64_t generation = 0);
    void retire_missing_manual_peer_admissions ();
    void bind_channel_owners (std::shared_ptr<runtime::peer_owner_tracker_t> owners);
    bool has_admitted_peer (const zlink::routing_id_t &peer_rid,
                            std::uint64_t lifecycle_generation) const;
    bool has_admitted_peer (const zlink::routing_id_t &peer_rid) const;
    static std::optional<std::uint64_t> admitted_peer_epoch (host::public_host_runtime_t &native,
                                                             const zlink::routing_id_t &peer_rid,
                                                             std::uint64_t lifecycle_generation);
    std::optional<std::uint64_t> admitted_peer_epoch (const zlink::routing_id_t &peer_rid,
                                                      std::uint64_t lifecycle_generation) const;
    struct observed_spot_authority_t
    {
        std::uint64_t target_node_generation = 0;
        std::uint64_t authority_owner_generation = 0;
        std::uint64_t owner_lease_generation = 0;
    };
    // actorJoin(28) originate fence-gate (cpp analog of dotnet's
    // _observedSpotAuthorities / ObserveSpotAuthority). The production
    // relocation-driven join records the Store-resolved target fence before
    // testing this gate. Observing an authority is not sufficient on its own --
    // the target peer must also be admitted at exactly the observed
    // lifecycle generation (checked at the call site, not here).
    void observe_spot_authority (const zlink::routing_id_t &target_node_rid,
                                 const std::string &target_spot_id,
                                 std::uint64_t object_generation,
                                 std::uint64_t target_node_generation,
                                 std::uint64_t authority_owner_generation,
                                 std::uint64_t owner_lease_generation);
    // Read-only lookup exposed for verification: the gate's only input.
    std::optional<observed_spot_authority_t>
    observed_spot_authority (const zlink::routing_id_t &target_node_rid,
                             const std::string &target_spot_id,
                             std::uint64_t object_generation) const;
    // Negotiated receive chunk limit from an accepted actorJoin(28)
    // admission reply (spec 51 §9), keyed by actor identity.
    std::optional<std::uint32_t>
    negotiated_receive_chunk_limit_bytes (const actor_ref_t &actor) const;
    std::string mesh_name () const;
    task_t<void> connect_peer_async (zlink::routing_id_t expected_routing_id,
                                     std::string endpoint,
                                     std::uint64_t expected_lifecycle_generation,
                                     std::string security_identity,
                                     bool automatic);
    task_t<void> expect_peer_async (zlink::routing_id_t expected_routing_id,
                                    std::string endpoint,
                                    std::uint64_t expected_lifecycle_generation,
                                    std::string security_identity);
    task_t<void> forget_peer_async (zlink::routing_id_t expected_routing_id, std::string endpoint);
    task_t<void> disconnect_peer_async (zlink::routing_id_t expected_routing_id,
                                        std::string endpoint,
                                        bool automatic);
    std::chrono::milliseconds default_request_timeout () const;
    std::optional<zlink::routing_id_t> routing_id () const;
    task_t<std::optional<zlink::routing_id_t>> routing_id_async () const;
    task_t<std::pair<std::string, std::optional<zlink::routing_id_t>>> identity_async () const;
    std::string listen_endpoint () const;
    object_role_t object_role () const;
    // The visitor borrows each name only for the duration of the config turn.
    void visit_channel_names (const std::function<void (const std::string &)> &visit) const;
    std::vector<std::string> channel_names () const;
    std::map<std::string, int> channel_weights () const;
    void set_channel_weight (const std::string &channel_name, int weight);
    int placement_weight () const;
    void set_placement_weight (int weight);
    std::int32_t actor_limit () const;
    std::int32_t spot_limit () const;
    /* Actors and Spots activated on this MeshNode in this process (runtime monitoring §5). */
    std::uint64_t active_actor_count () const;
    std::uint64_t active_spot_count () const;
    /* MeshNode §5.1: this MeshNode's one activation admission record. */
    detail::activation_admission_t &activation_admission () const;
    void application_work_enqueued () noexcept;
    void application_work_started () noexcept;
    void application_work_finished () noexcept;
    void note_local_node_submit_attempt ();
    void local_application_work_finished () noexcept;
    std::uint64_t pending_application_callbacks () const noexcept;
    std::uint64_t active_application_callbacks () const noexcept;
    std::size_t pending_transport_operations () const noexcept;
    std::uint64_t active_completion_waiters () const noexcept;

    static std::shared_ptr<mesh_node_runtime_t> from (zlink_builder_t &builder,
                                                      const std::string &mesh_name);
    static std::vector<std::shared_ptr<mesh_node_builder_state_t>>
    registrations (zlink_builder_t &builder);

  private:
    static bool retains_manual_peer_owned (const mesh_node_builder_state_t &state,
                                           const zlink::routing_id_t &expected_routing_id,
                                           const std::string &endpoint);

    friend struct mesh_node_runtime_session_relocation_test_access_t;
    friend struct mesh_node_runtime_actor_join_test_access_t;

    struct session_relocation_checkpoint_t
    {
        runtime::stateful::object_ref_t source;
        bound_session_relocation_route_t session;
        host::session_relocation_seal_result_t seal;
    };

    struct session_relocation_seal_outcome_t
    {
        bool completed = false;
        bool recovery_required = false;
        bool shutting_down = false;
        std::vector<session_relocation_checkpoint_t> checkpoints;
    };

    // Keep the remote Join coroutine frame small enough for GCC 13.  The
    // public entry point owns only local dispatch; remote admission and the
    // sealed transfer each have a separate named coroutine frame.
    struct remote_actor_join_state_t;

    task_t<void>
    await_actor_relocation_publication (const actor_ref_t &actor,
                                        std::chrono::steady_clock::time_point deadline);
    task_t<actor_join_reply_t>
    join_remote_application_actor_to_spot (std::shared_ptr<remote_actor_join_state_t> state,
                                           std::optional<observed_spot_authority_t> observed);
    task_t<actor_join_reply_t>
    admit_remote_application_actor_join (std::shared_ptr<remote_actor_join_state_t> state);
    task_t<void> await_actor_join_capture (const remote_actor_join_state_t &state);
    task_t<actor_join_reply_t>
    seal_remote_application_actor_join (std::shared_ptr<remote_actor_join_state_t> state);
    task_t<actor_join_reply_t>
    seal_remote_application_actor_join_call (std::shared_ptr<remote_actor_join_state_t> state);
    task_t<actor_join_reply_t>
    prepare_remote_application_actor_join (std::shared_ptr<remote_actor_join_state_t> state);
    task_t<void>
    settle_remote_application_actor_join_source (std::shared_ptr<remote_actor_join_state_t> state,
                                                 runtime::stateful::relocation_result_t relocated,
                                                 actor_ref_t target_actor);
    task_t<void>
    finalize_remote_application_actor_join (std::shared_ptr<remote_actor_join_state_t> state,
                                            actor_ref_t target_actor);
    // `reply` is the application reply the target carried, or nullopt when it carried none. A
    // reply may have 0 bytes, so `joined.reply` alone cannot tell the two apart.
    task_t<result_t<void>> deliver_actor_join (actor_ref_t actor,
                                               std::uint64_t operation_high,
                                               std::uint64_t operation_low,
                                               const result_t<actor_join_reply_t> &joined,
                                               std::optional<zlink::message_t> reply);
    void assign_remote_actor_join_operation_id (remote_actor_join_state_t &state);
    task_t<actor_join_reply_t> fail_remote_actor_join (const remote_actor_join_state_t &state,
                                                       const result_t<actor_join_reply_t> &failed,
                                                       std::string message);
    task_t<bool> abort_remote_actor_join_seal (std::shared_ptr<remote_actor_join_state_t> state);
    task_t<runtime::messaging::message_parts_t>
    request_actor_join_spot_route (const runtime::spot_address_t &target,
                                   runtime::messaging::message_parts_t encoded,
                                   std::chrono::milliseconds timeout);
    task_t<actor_join_reply_t>
    admit_remote_application_actor_join_via_wire (std::shared_ptr<remote_actor_join_state_t> state,
                                                  observed_spot_authority_t observed);

  private:
    struct startup_configuration_t
    {
        std::string mesh_name;
        std::chrono::milliseconds default_request_timeout;
        object_role_t object_role;
        std::int32_t actor_limit;
        std::int32_t spot_limit;
        std::vector<std::string> channel_names;
    };
    std::shared_ptr<const startup_configuration_t> startup_configuration () const;
    static std::vector<std::string> channel_names_on_lane (const mesh_node_builder_state_t &state);

    //  Coroutine: parameters are taken by value so the frame owns them for
    //  the whole suspended seal exchange (callers pass temporaries).
    task_t<session_relocation_seal_outcome_t> seal_bound_sessions (
      std::vector<std::pair<runtime::stateful::object_ref_t, authority_snapshot_t>> participants,
      runtime::protocol::relocation_id_t relocation,
      runtime::protocol::relocation_coordinator_fence_t coordinator,
      zlink::routing_id_t target_node,
      std::uint64_t target_node_generation,
      std::chrono::milliseconds timeout,
      std::chrono::steady_clock::time_point operation_deadline,
      runtime::foundation::operation_scope_t scope =
        runtime::foundation::operation_scope_t::request);
    task_t<std::optional<std::vector<runtime::stateful::relocation_session_binding_t>>>
    capture_session_bindings (
      std::vector<std::pair<runtime::stateful::object_ref_t, authority_snapshot_t>> participants,
      runtime::protocol::relocation_id_t relocation,
      runtime::protocol::relocation_coordinator_fence_t coordinator,
      zlink::routing_id_t target_node,
      std::uint64_t target_node_generation,
      std::shared_ptr<session_relocation_seal_outcome_t> outcome,
      std::shared_ptr<bool> attempted,
      std::chrono::steady_clock::time_point operation_deadline);
    static runtime::stateful::relocation_session_binding_t
    make_session_binding (const session_relocation_checkpoint_t &checkpoint);
    runtime::protocol::session_relocation_route_t
    make_session_relocation_abort (const session_relocation_checkpoint_t &checkpoint) const;
    task_t<bool>
    abort_bound_sessions (const std::vector<session_relocation_checkpoint_t> &checkpoints);
    task_t<bool> abort_bound_sessions_with (
      std::vector<session_relocation_checkpoint_t> checkpoints,
      std::function<task_t<bool> (const zlink::routing_id_t &,
                                  const runtime::protocol::session_relocation_route_t &)>
        send_route);
    task_t<void> abort_relocation_session_routes (session_relocation_seal_outcome_t &session_seal);
    task_t<void>
    clear_relocation_session_terminals (session_relocation_seal_outcome_t &session_seal);

    struct peer_callback_gate_t
    {
        std::mutex mutex;
        std::condition_variable changed;
        bool stopping = false;
        std::size_t active = 0;
    };

    struct message_follow_subscription_state_t;

    static result_t<actor_join_reply_t>
    actor_join_reply_from_completion (const host::receive_record_t &record,
                                      const std::vector<zlink::message_t> &parts,
                                      const actor_ref_t &actor,
                                      const std::shared_ptr<mesh_node_builder_state_t> &state);
    // Classifies a Node direct target before submit. Topology decides admitted
    // and not-required peers without a lookup; only a target unknown to the
    // topology is looked up in the Location Store.
    std::optional<zlink::submit_result_t>
    classify_node_target_from_topology (const zlink::routing_id_t &target, bool &unknown) const;
    task_t<std::optional<zlink::submit_result_t>>
    classify_unknown_node_target (const zlink::routing_id_t &target) const;
    task_t<std::optional<zlink::submit_result_t>>
    lookup_unknown_node_target (zlink::routing_id_t target) const;
    template <typename Classified, typename Known, typename Unknown>
    auto dispatch_node_request (const zlink::routing_id_t &target,
                                Classified &&classified,
                                Known &&known,
                                Unknown &&unknown) -> decltype (known ());
    void submit_node_request_reply (
      const zlink::routing_id_t &target,
      runtime::messaging::message_parts_t parts,
      std::chrono::milliseconds timeout,
      request_receiver_t<result_t<runtime::messaging::message_parts_t>> receiver);
    void request_unknown_node_reply (
      zlink::routing_id_t target,
      runtime::messaging::message_parts_t parts,
      std::chrono::milliseconds timeout,
      task_t<std::optional<zlink::submit_result_t>> classification,
      request_receiver_t<result_t<runtime::messaging::message_parts_t>> receiver);

    task_t<zlink::submit_result_t>
    request_to_unknown_node (const zlink::routing_id_t &target,
                             std::vector<zlink::message_t> parts,
                             host::pending_operation_t &operation_id,
                             std::chrono::milliseconds timeout,
                             task_t<std::optional<zlink::submit_result_t>> classification);
    task_t<zlink::submit_result_t> send_to_unknown_node (zlink::routing_id_t target,
                                                         std::vector<zlink::message_t> parts);
    void configure_relocation_metric_context (
      runtime::stateful::eligible_relocation_unit_t::canonical_wire_context_t &wire,
      runtime::stateful::object_kind_t kind,
      const std::string &stable_type) const;
    std::shared_ptr<mesh_node_builder_state_t> _state;
    std::shared_ptr<const startup_configuration_t> _startup_configuration;
    serializer_registry_t *_serializers = nullptr;
    std::shared_ptr<location_repository_t> _user_spot_store;
    host::user_spot_materializer_t _user_spot_materializer;
    host::user_spot_closer_t _user_spot_closer;
    host::spot_route_fence_resolver_t _spot_route_fence_resolver;
    std::function<task_t<std::optional<runtime::spot_address_t>> (actor_ref_t)>
      _actor_route_resolver;
    std::function<void (const runtime::protocol::actor_route_fence_t &)> _actor_route_invalidator;
    std::chrono::milliseconds _owner_lease_fencing_margin{5'000};
    std::chrono::milliseconds _session_relocation_seal_timeout =
      zlink::framework::detail::default_session_relocation_seal_timeout;
    host::actor_create_operation_target_t _actor_create_target;

    mutable runtime::state_lane_t _observed_spot_authority_lane;
    std::map<std::string, observed_spot_authority_t> _observed_spot_authorities;
    void record_negotiated_receive_chunk_limit (const actor_ref_t &actor,
                                                std::uint32_t limit_bytes);
    std::uint64_t negotiated_receive_chunk_limit_bytes (
      const std::vector<runtime::stateful::object_ref_t> &sources) const;

    mutable runtime::state_lane_t _negotiated_receive_chunk_limit_lane;
    std::map<std::string, std::uint32_t> _negotiated_receive_chunk_limits;
    host::instance_spot_activation_materializer_t _instance_spot_materializer;
    std::shared_ptr<runtime::stateful::authority_relocation_port_t> _relocation_authority;
    std::shared_ptr<runtime::stateful::aggregate_authority_port_t> _aggregate_relocation_authority;
    runtime::stateful::relocation_limits_t _relocation_limits;
    std::function<std::optional<location_owner_token_t> ()> _instance_spot_owner;
    std::function<std::optional<location_owner_token_t> ()> _session_route_owner_resolver;
    std::function<task_t<std::optional<bound_session_relocation_route_t>> (
      const runtime::stateful::object_ref_t &)>
      _bound_session_relocation_resolver;
    stateful_dispatch_configuration_t _stateful_dispatch_configuration;
    runtime::live_location_reader_t *_request_sources = nullptr;
    runtime::mesh::raw_mesh_node_owner_t::operation_owner_resolver_t _operation_owner_resolver;
    std::optional<host::bound_session_operations_t> _bound_session_operations;
    std::function<void (const runtime::protocol::session_relocation_route_t &)>
      _late_session_route_update_reporter;
    std::function<void (const std::map<std::string, int> &, int, std::uint64_t)>
      _descriptor_publisher;
    std::shared_ptr<host::public_host_runtime_t> _node;
    delay_owner_t *_delay_owner = nullptr;
    std::shared_ptr<peer_callback_gate_t> _peer_callback_gate =
      std::make_shared<peer_callback_gate_t> ();

    runtime::state_lane_t _message_follow_subscription_lane;
    message_follow_subscription_id_t _next_message_follow_subscription_id = 1;
    std::map<message_follow_subscription_id_t, std::shared_ptr<message_follow_subscription_state_t>>
      _message_follow_subscriptions;
    std::map<std::string, host::spot_handle_t> _spots;

    std::atomic_uint64_t _pending_application_callbacks{0};
    std::atomic_uint64_t _active_application_callbacks{0};
    std::atomic_uint64_t _active_completion_waiters{0};
    std::mutex _completion_mutex;
    std::condition_variable _completion_ready;
};

} // namespace zlink::framework::detail
