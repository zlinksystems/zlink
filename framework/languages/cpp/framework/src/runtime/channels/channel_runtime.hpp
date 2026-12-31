/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/messaging/wire_body.hpp"
#include <atomic>
#include <variant>

#include <boost/asio/awaitable.hpp>

#include <zlink/framework/contracts/channels/channel.hpp>
#include <zlink/framework/contracts/codecs/serializer.hpp>
#include <zlink/framework/contracts/configuration/services.hpp>
#include <zlink/framework/contracts/handlers/handler_registry.hpp>
#include <zlink/Contracts/Core/context.hpp>

#include "runtime/channels/channel_pending_requests.hpp"
#include "runtime/foundation/operation_registry.hpp"
#include "runtime/channels/channel_runtime_bundle.hpp"
#include "runtime/channels/route_channel_registration.hpp"
#include "runtime/channels/route_channel_runtime.hpp"
#include "runtime/configuration/request_defaults.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/client_call_codec.hpp"

#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <set>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <typeindex>
#include <vector>

namespace zlink::framework::runtime::protocol
{
struct wire_operation_id_t;
}

namespace zlink::framework::detail
{

struct mesh_node_builder_state_t;
class channel_runtime_state_t;
class monitoring_runtime_state_t;
class stream_runtime_state_t;
class channel_native_client_t;
class channel_native_publisher_t;

class zlink_builder_access_t
{
  public:
    static std::shared_ptr<zlink::context_t> shared_core_context (const zlink_builder_t &builder);
    static void bind_shared_core_context (zlink_builder_t &builder,
                                          std::shared_ptr<zlink::context_t> context);
};

// ClientServer server는 listener 하나만 연다. Bind endpoint가 정확히 하나가 아니면 설정 오류다.
const std::string &client_server_bind_endpoint (const channel_capability_snapshot_t &server);

} // namespace zlink::framework::detail

namespace zlink::framework::runtime
{
class offload_executor_t;
class spot_address_resolver_t;
class listener_status_registry_t;
} // namespace zlink::framework::runtime

namespace zlink::framework::detail
{

result_t<void> validate_channel_native_reply (const runtime::messaging::message_parts_t &parts);

class capability_builder_state_t
{
  public:
    channel_capability_snapshot_t *target = nullptr;
    channel_capability_snapshot_t snapshot;
};

class channel_builder_state_t
{
  public:
    explicit channel_builder_state_t (std::string name) : snapshot{std::move (name)} {}

    channel_snapshot_t *target = nullptr;
    channel_snapshot_t snapshot;
};

class route_channel_builder_state_t
{
  public:
    explicit route_channel_builder_state_t (std::string router_channel_id) :
        registration (std::move (router_channel_id))
    {
    }

    route_channel_registration_t registration;
};

class route_client_state_t
{
  public:
    route_client_state_t (std::shared_ptr<channel_runtime_state_t> runtime,
                          serializer_registry_t &serializers);

    static void admit_outbound (const std::shared_ptr<route_client_state_t> &state);
    std::shared_ptr<channel_runtime_state_t> runtime;
    serializer_registry_t *serializers;
};

struct instance_spot_request_context_t
{
    instance_spot_request_context_t (std::chrono::steady_clock::time_point deadline,
                                     runtime::protocol::wire_operation_id_t &operation);

    std::chrono::milliseconds remaining () const;

    const std::chrono::steady_clock::time_point deadline;
    const std::chrono::system_clock::time_point activation_deadline;
    runtime::protocol::wire_operation_id_t &operation;
    std::optional<std::pair<zlink::routing_id_t, std::uint64_t>> selected_run;
    std::set<std::pair<std::string, std::uint64_t>> excluded_runs;
    std::exception_ptr last_refusal;
    std::optional<std::pair<std::string, std::uint64_t>> moving_run;
    std::string moving_version;
};

class channel_runtime_state_t
{
  public:
    std::shared_ptr<runtime::spot_address_resolver_t> spot_resolver;
    using instance_spot_send_t = std::function<task_t<result_t<void>> (
      const spot_id_t &,
      const spot_activation_intent_t &,
      const std::optional<runtime::spot_address_t> &,
      const std::string &,
      std::type_index,
      std::function<serialized_payload_t (serializer_registry_t &)>,
      const std::map<std::string, std::string> &,
      std::chrono::system_clock::time_point)>;
    using instance_spot_request_t = std::function<request_task_t<zlink::message_t> (
      const spot_id_t &,
      const spot_activation_intent_t &,
      const std::optional<runtime::spot_address_t> &,
      std::string,
      std::function<serialized_payload_t (serializer_registry_t &)>,
      instance_spot_request_context_t &,
      std::map<std::string, std::string>)>;
    using mesh_node_send_t = std::function<task_t<result_t<void>> (
      const zlink::routing_id_t &, runtime::messaging::message_parts_t)>;
    using mesh_node_request_t =
      std::function<void (const zlink::routing_id_t &,
                          runtime::messaging::message_parts_t,
                          std::chrono::milliseconds,
                          request_receiver_t<result_t<runtime::messaging::message_parts_t>>)>;
    using mesh_channel_send_t =
      std::function<task_t<result_t<void>> (runtime::messaging::message_parts_t)>;
    using mesh_channel_request_t =
      std::function<request_task_t<result_t<runtime::messaging::message_parts_t>> (
        runtime::messaging::message_parts_t, std::chrono::milliseconds)>;
    using legacy_client_server_send_t = std::function<task_t<void> (
      std::string, std::string, zlink::message_t, std::map<std::string, std::string>)>;
    using legacy_client_server_request_t =
      std::function<request_task_t<zlink::message_t> (std::string,
                                                      std::string,
                                                      zlink::message_t,
                                                      std::chrono::steady_clock::time_point,
                                                      std::map<std::string, std::string>)>;
    using client_server_send_t =
      std::function<task_t<void> (std::string_view,
                                  std::string_view,
                                  detail::wire_body_t,
                                  const std::map<std::string, std::string> &)>;
    using client_server_request_t = std::function<void (std::string_view,
                                                        std::string_view,
                                                        detail::wire_body_t,
                                                        std::chrono::steady_clock::time_point,
                                                        const std::map<std::string, std::string> &,
                                                        request_receiver_t<encoded_payload_t>)>;
    using fanout_publish_t = std::function<task_t<void> (
      std::string, std::string, std::string, zlink::message_t, std::chrono::milliseconds)>;
    using spot_mesh_send_t =
      std::function<task_t<result_t<void>> (const zlink::routing_id_t &,
                                            const std::string &,
                                            spot_route_version_t,
                                            runtime::messaging::message_parts_t)>;
    using spot_mesh_request_t =
      std::function<request_task_t<result_t<runtime::messaging::message_parts_t>> (
        const zlink::routing_id_t &,
        const std::string &,
        spot_route_version_t,
        runtime::messaging::message_parts_t,
        std::chrono::milliseconds)>;

    std::map<std::string, channel_snapshot_t> channels;

    mutable runtime::state_lane_t lane;
    std::shared_ptr<runtime::foundation::operation_registry_t> resolver_operations{
      runtime::foundation::operation_registry_t::create_scheduled (lane)};
    std::chrono::milliseconds default_request_timeout{
      runtime::configuration::default_request_timeout};
    const std::shared_ptr<std::atomic_size_t> pending = std::make_shared<std::atomic_size_t> (0);
    channel_pending_requests_t pending_requests;
    std::map<std::string, std::shared_ptr<channel_runtime_bundle_t>> server_bundles;
    std::map<std::string, std::shared_ptr<channel_runtime_bundle_t>> client_bundles;
    std::map<std::string, std::shared_ptr<channel_runtime_bundle_t>> publisher_bundles;
    std::map<std::string, std::shared_ptr<channel_runtime_bundle_t>> subscriber_bundles;
    std::map<std::string, std::shared_ptr<channel_native_client_t>> native_clients;
    std::map<std::string, std::shared_ptr<channel_native_publisher_t>> native_publishers;
    std::map<std::string, std::shared_ptr<route_channel_runtime_t>> route_channels;
    struct mesh_node_transport_t
    {
        mesh_node_send_t send;
        mesh_node_request_t request;
    };
    using mesh_node_transport_ptr_t = std::shared_ptr<const mesh_node_transport_t>;
    using node_transport_t = std::
      variant<std::monostate, std::shared_ptr<route_channel_runtime_t>, mesh_node_transport_ptr_t>;
    // Node direct and Spot send transports by name, published when a route channel
    // is initialized or a MeshNode or Spot transport is bound. Submit reads with
    // one atomic load (08-messaging-hot-path E2: prepared at change time). A
    // route channel name takes precedence and is retained when the index is published.
    struct node_transport_index_t
    {
        struct entry_t
        {
            using request_encoder_t =
              runtime::messaging::message_parts_t (runtime::messaging::client_call_codec_t::*) (
                runtime::messaging::envelope_header_t &&,
                encoded_payload_t,
                std::shared_ptr<const request_type_plan_t>,
                std::shared_ptr<const std::string>) const;
            entry_t (std::string_view channel_name,
                     node_transport_t transport,
                     request_encoder_t encode_request =
                       &runtime::messaging::client_call_codec_t::encode_payload_parts) :
                transport (std::move (transport)),
                request_channel_fields (
                  runtime::messaging::encode_request_channel_header_fields (channel_name)),
                encode_request (encode_request)
            {
            }

            node_transport_t transport;
            std::string request_channel_fields;
            request_encoder_t encode_request;
        };
        std::map<std::string, entry_t> nodes;
        std::map<std::string, spot_mesh_send_t> spot_mesh_senders;
    };
    std::shared_ptr<const node_transport_index_t> node_transports =
      std::make_shared<const node_transport_index_t> ();
    // Route channel initialization runs outside the state lane and binding
    // runs on it, so a publication retries until it replaces the index it
    // copied; no change is lost.
    void publish_node_transports (const std::function<void (node_transport_index_t &)> &change)
    {
        auto current = std::atomic_load_explicit (&node_transports, std::memory_order_acquire);
        for (;;) {
            auto next = std::make_shared<node_transport_index_t> (*current);
            change (*next);
            if (std::atomic_compare_exchange_weak_explicit (
                  &node_transports, &current,
                  std::shared_ptr<const node_transport_index_t> (std::move (next)),
                  std::memory_order_acq_rel, std::memory_order_acquire))
                return;
        }
    }
    // Which transport carries each route channel. Every route send and request reads it, so
    // it is published as an immutable snapshot that readers load without the state lane;
    // the bind and unbind calls change it on the lane, one copy per change.
    struct channel_transport_index_t
    {
        std::map<std::string, mesh_channel_send_t> mesh_channel_senders;
        std::map<std::string, mesh_channel_request_t> mesh_channel_requesters;
        std::map<std::string, client_server_send_t> client_server_senders;
        std::map<std::string, client_server_request_t> client_server_requesters;
        bool auto_connect_active = false;
        bool shutdown = false;
        bool closed = false;
        void ensure_transport_open () const;
    };
    // Bind, unbind and lifecycle changes run on the lane. A caller holds the
    // channel state through reply, so every published callback stays valid
    // until the state is released. Appending never moves existing snapshots.
    std::deque<channel_transport_index_t> transport_versions{1};
    std::atomic<const channel_transport_index_t *> channel_transports{&transport_versions.front ()};

    const channel_transport_index_t &transport_index () const noexcept
    {
        return *channel_transports.load (std::memory_order_acquire);
    }

    void
    publish_channel_transports (const std::function<void (channel_transport_index_t &)> &change)
    {
        auto next = transport_versions.back ();
        change (next);
        transport_versions.push_back (std::move (next));
        channel_transports.store (&transport_versions.back (), std::memory_order_release);
    }
    std::map<std::string, fanout_publish_t> fanout_publishers;
    std::map<std::string, spot_mesh_request_t> spot_mesh_requesters;
    instance_spot_send_t instance_spot_sender;
    instance_spot_request_t instance_spot_requester;
    std::map<std::string, route_handler_registry_t> route_handlers;
    // Append-only versions updated on the lane so receive loops read without
    // libstdc++ shared_ptr atomic spinlock contention.
    std::deque<std::map<std::string, int>> server_peer_weight_versions{1};
    std::atomic<const std::map<std::string, int> *> server_peer_weight_overrides{
      &server_peer_weight_versions.front ()};
    std::function<void ()> server_options_changed;
    std::function<void ()> store_server_options_changed;
    std::function<void (const std::string &, const std::string &)>
      client_server_manual_endpoint_added;
    std::function<void (const std::string &, const std::string &)>
      client_server_manual_endpoint_removed;
    std::map<std::string, std::uint64_t> weighted_discovery_cursors;
    std::map<std::string, std::string> last_discovery_request_endpoints;
    dispatch_options_t dispatch;
    serializer_registry_t *serializers = nullptr;
    std::shared_ptr<monitoring_runtime_state_t> monitoring;
    std::shared_ptr<runtime::listener_status_registry_t> listener_statuses;
    std::shared_ptr<zlink::context_t> core_context;
    std::map<std::string, std::string> fanout_publisher_advertise_hosts;
    // The host owns the start transition; standalone builders have no host boundary.
    // Set once on the lane during configuration (add_zlink_framework, before run) and
    // immutable afterwards, so callers read it without a lock.
    std::function<std::pair<bool, bool> ()> runtime_admission;
    void admit_outbound () const;
    std::chrono::milliseconds request_timeout (const std::string &channel_name) const
    {
        const auto found = channels.find (channel_name);
        if (found != channels.end () && found->second.default_request_timeout)
            return *found->second.default_request_timeout;
        return default_request_timeout;
    }
};

task_t<std::optional<runtime::spot_address_t>>
resolve_request_spot_address (const std::shared_ptr<channel_runtime_state_t> &state,
                              const std::shared_ptr<runtime::spot_address_resolver_t> &resolver,
                              const spot_id_t &target,
                              bool instance,
                              std::chrono::steady_clock::time_point deadline);

struct request_instance_activation_t
{
    static task_t<void>
    run (const std::shared_ptr<channel_runtime_state_t> &state,
         const std::shared_ptr<runtime::spot_address_resolver_t> &resolver,
         channel_runtime_state_t::instance_spot_request_t activate,
         const spot_id_t &target,
         const spot_activation_intent_t &intent,
         std::optional<runtime::spot_address_t> address,
         const std::string &packet_name,
         const std::function<serialized_payload_t (serializer_registry_t &)> &encode_payload,
         std::chrono::steady_clock::time_point deadline,
         const std::map<std::string, std::string> &metadata,
         const request_receiver_t<encoded_payload_t> &receiver);
};

class zlink_builder_state_t
{
  public:
    zlink_builder_state_t ();
    ~zlink_builder_state_t ();

    std::string node_name;
    std::shared_ptr<channel_runtime_state_t> runtime = std::make_shared<channel_runtime_state_t> ();
    std::map<std::string, std::shared_ptr<mesh_node_builder_state_t>> mesh_nodes;
    std::map<std::string, std::shared_ptr<route_channel_builder_state_t>> route_channels;
    std::shared_ptr<stream_runtime_state_t> stream_runtime;
    std::shared_ptr<zlink::context_t> core_context;
};

class channel_runtime_t
{
  public:
    explicit channel_runtime_t (std::shared_ptr<channel_runtime_state_t> state);

    void bind_runtime_admission (std::function<std::pair<bool, bool> ()> admission)
    {
        _state->lane.run_sync ([&] { _state->runtime_admission = std::move (admission); });
    }
    void admit_outbound () const { _state->admit_outbound (); }

    std::vector<channel_snapshot_t> channel_snapshots () const;

    result_t<zlink::message_t>
    dispatch_request (std::string channel_name,
                      std::string topic,
                      std::string packet_name,
                      service_provider_t &services,
                      serializer_registry_t &serializers,
                      const handler_registry_t &handlers,
                      const zlink::message_t &message,
                      const detail::inbound_message_context_t &inbound = {}) const;

    task_t<result_t<zlink::message_t>>
    dispatch_request_async (std::string channel_name,
                            std::string topic,
                            std::string packet_name,
                            service_provider_t &services,
                            serializer_registry_t &serializers,
                            const handler_registry_t &handlers,
                            zlink::message_t message,
                            detail::inbound_message_context_t inbound = {}) const;

    task_t<zlink::message_t>
    dispatch_request_in_handler (std::string channel_name,
                                 std::string topic,
                                 std::string packet_name,
                                 service_provider_t &services,
                                 serializer_registry_t &serializers,
                                 const handler_registry_t &handlers,
                                 zlink::message_t message,
                                 detail::inbound_message_context_t inbound) const;

    task_t<result_t<zlink::message_t>>
    dispatch_request_on_handler_executor (std::string channel_name,
                                          std::string topic,
                                          std::string packet_name,
                                          service_provider_t &services,
                                          serializer_registry_t &serializers,
                                          const handler_registry_t &handlers,
                                          zlink::message_t message,
                                          detail::inbound_message_context_t inbound) const;

    result_t<void> dispatch_send (std::string channel_name,
                                  std::string topic,
                                  std::string packet_name,
                                  service_provider_t &services,
                                  serializer_registry_t &serializers,
                                  const handler_registry_t &handlers,
                                  const zlink::message_t &message,
                                  const detail::inbound_message_context_t &inbound = {}) const;

    task_t<void> dispatch_send_async (std::string channel_name,
                                      std::string topic,
                                      std::string packet_name,
                                      service_provider_t &services,
                                      serializer_registry_t &serializers,
                                      const handler_registry_t &handlers,
                                      zlink::message_t message,
                                      detail::inbound_message_context_t inbound) const;

    task_t<zlink::message_t>
    dispatch_send_in_handler (std::string channel_name,
                              std::string topic,
                              std::string packet_name,
                              service_provider_t &services,
                              serializer_registry_t &serializers,
                              const handler_registry_t &handlers,
                              zlink::message_t message,
                              detail::inbound_message_context_t inbound) const;

    task_t<void>
    dispatch_send_on_handler_executor (std::string channel_name,
                                       std::string topic,
                                       std::string packet_name,
                                       service_provider_t &services,
                                       serializer_registry_t &serializers,
                                       const handler_registry_t &handlers,
                                       zlink::message_t message,
                                       detail::inbound_message_context_t inbound) const;


    result_t<std::uint64_t> reserve_outbound_request (std::string channel_name);
    result_t<void> complete_outbound_reply (std::uint64_t request_seq);
    result_t<void> cancel_outbound_request (std::uint64_t request_seq);
    void close ();
    void shutdown ();
    /* Live manual endpoint mutation for a client channel (endpoint
     * connections contract): requests iterate the same bundle set. */
    void add_client_manual_connection (const std::string &channel_name,
                                       const std::string &endpoint);
    void remove_client_manual_connection (const std::string &channel_name,
                                          const std::string &endpoint);
    void add_subscriber_manual_connection (const std::string &channel_name,
                                           const std::string &endpoint);
    void remove_subscriber_manual_connection (const std::string &channel_name,
                                              const std::string &endpoint);
    std::size_t pending_count () const noexcept;
    std::shared_ptr<std::atomic_size_t> outbound_pending_counter () const noexcept
    {
        return _state->pending;
    }
    void bind_serializers (serializer_registry_t &serializers) noexcept;
    void
    bind_listener_statuses (std::shared_ptr<runtime::listener_status_registry_t> statuses) noexcept;
    void bind_core_context (std::shared_ptr<zlink::context_t> context);
    std::shared_ptr<zlink::context_t> core_context () const;
    void bind_fanout_advertise_hosts (std::map<std::string, std::string> hosts) noexcept;
    void initialize_manual_channel_publishers ();
    void close_manual_channel_publishers ();
    void bind_spot_mesh_transport (std::string mesh_name,
                                   channel_runtime_state_t::spot_mesh_send_t send,
                                   channel_runtime_state_t::spot_mesh_request_t request);
    void bind_spot_address_resolver (
      std::shared_ptr<runtime::spot_address_resolver_t> resolver) noexcept;
    void bind_instance_spot_activator (channel_runtime_state_t::instance_spot_send_t send,
                                       channel_runtime_state_t::instance_spot_request_t request);
    void bind_mesh_node_transport (std::string mesh_name,
                                   channel_runtime_state_t::mesh_node_send_t send,
                                   channel_runtime_state_t::mesh_node_request_t request);
    void bind_mesh_channel_transport (std::string channel_name,
                                      channel_runtime_state_t::mesh_channel_send_t send,
                                      channel_runtime_state_t::mesh_channel_request_t request);
    void
    bind_client_server_transport (std::string channel_name,
                                  channel_runtime_state_t::legacy_client_server_send_t send,
                                  channel_runtime_state_t::legacy_client_server_request_t request);
    void bind_client_server_receiver_transport (
      std::string channel_name,
      channel_runtime_state_t::client_server_send_t send,
      channel_runtime_state_t::client_server_request_t request);
    void unbind_client_server_transport (const std::string &channel_name) noexcept;
    void bind_fanout_transport (std::string channel_name,
                                channel_runtime_state_t::fanout_publish_t publish);
    void unbind_fanout_transport (const std::string &channel_name) noexcept;
    runtime::offload_executor_t &state_executor () const noexcept
    {
        return _state->lane.executor ();
    }
    std::shared_ptr<runtime::runtime_failure_collector_t> runtime_failures () const
    {
        return runtime_failures_for (_state->monitoring);
    }
    std::optional<logger_t<>> diagnostics_logger () const
    {
        if (!_state->monitoring)
            return std::nullopt;
        return _state->monitoring->diagnostics_logger;
    }
    dispatch_options_t dispatch_options () const;
    const dispatch_options_t &dispatch_options_ref () const noexcept { return _state->dispatch; }
    void mark_auto_connect_active ();
    void drain () noexcept;
    void publish_socket_event (const std::string &channel_name,
                               socket_event_kind_t event,
                               std::string local_address = {},
                               std::string remote_address = {}) const;
    void set_server_weight (const std::string &channel_name, int value);
    void bind_server_options_changed (std::function<void ()> notify);
    void bind_store_server_options_changed (std::function<void ()> notify);
    void bind_client_server_manual_connection_hooks (
      std::function<void (const std::string &, const std::string &)> added,
      std::function<void (const std::string &, const std::string &)> removed);
    std::optional<int> server_peer_weight_override (const std::string &channel_name) const;

    static channel_runtime_t from (const message_bus_t &bus);

  private:
    std::shared_ptr<channel_runtime_state_t> _state;
};

} // namespace zlink::framework::detail
