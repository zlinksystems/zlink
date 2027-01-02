/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/actors/actor.hpp>

#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/actors/bound_session_relay_source.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/execution/state_lane.hpp"
#include <zlink/framework/contracts/channels/channel.hpp>
#include <zlink/framework/contracts/dispatch/execution.hpp>

#include <functional>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <set>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::runtime::protocol
{
struct bound_session_replaced_t;
struct bound_session_send_t;
struct actor_route_fence_t;
struct request_source_fence_t;
struct session_relocation_route_t;
} // namespace zlink::framework::runtime::protocol

namespace zlink::framework::runtime::stateful
{
struct stream_binding_t;
class stream_session_registry_t;
struct stream_push_diagnostics_t;
} // namespace zlink::framework::runtime::stateful

namespace zlink::framework::runtime::host
{
class public_host_runtime_t;
}

namespace zlink::framework::runtime
{
struct admitted_bound_session_reply_target_t;
}

namespace zlink::framework::detail
{

inline constexpr char actor_message_channel_name[] = "actor";

runtime::messaging::message_parts_t
encode_actor_packet (const runtime::messaging::envelope_header_t &header, zlink::message_t body);
result_t<runtime::messaging::envelope_header_t> decode_actor_packet_header (
  const zlink::message_t &header, stream_message_kind_t expected_kind, bool capture_flow);
result_t<runtime::messaging::envelope_header_t>
decode_actor_packet_header (const runtime::messaging::message_parts_t &parts,
                            stream_message_kind_t expected_kind,
                            bool capture_flow);
runtime::messaging::message_parts_t
encode_actor_reply (const runtime::messaging::envelope_header_t &header, zlink::message_t body);
result_t<std::optional<zlink::message_t>>
decode_actor_reply (const runtime::messaging::message_parts_t &parts);

class bound_session_delivery_fence_t;

inline constexpr std::string_view local_actor_node_placeholder = "local";
inline constexpr std::string_view bound_session_relay_binding_key =
  "__zlink.boundSessionRelayBinding";
inline constexpr std::string_view bound_session_relay_sequence_key =
  "__zlink.boundSessionRelaySequence";

inline bool is_local_actor_ref (const actor_ref_t &actor_ref)
{
    return actor_ref.node_rid ().value () == local_actor_node_placeholder;
}

class stream_relay_dispatch_scope_t final
{
  public:
    explicit stream_relay_dispatch_scope_t (
      stream_header_t header, std::shared_ptr<stream_reply_submission_t> reply_submission = {});
    ~stream_relay_dispatch_scope_t () noexcept;

    stream_relay_dispatch_scope_t (const stream_relay_dispatch_scope_t &) = delete;
    stream_relay_dispatch_scope_t &operator= (const stream_relay_dispatch_scope_t &) = delete;
};

std::optional<stream_header_t> current_stream_relay_dispatch ();
std::shared_ptr<stream_reply_submission_t> current_stream_reply_submission ();

struct actor_bound_session_route_t
{
    zlink::routing_id_t node_rid;
    std::optional<zlink::routing_id_t> session_rid;
    std::uint64_t object_generation = 0;
    std::uint64_t node_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    std::uint64_t owner_lease_generation = 0;
    std::uint64_t binding_generation = 0;
    std::uint64_t binding_token = 0;
    std::uint64_t session_sequence = 0;
    //  A relocation-target route does not know the source's relay
    //  high-water (command 43/44 carry no numeric high-water by spec 20).
    //  The first positive sequence admitted on the exact route becomes the
    //  baseline; ordinary initial binds keep the known baseline 0.
    bool session_sequence_baseline_unknown = false;
    //  Session-Actor binding §4: the Session owner host's descriptor
    //  (OwnerId, LeaseGeneration), stored at bind and carried unchanged by
    //  commands 42, 51 and 54. Empty when the route has no binding identity.
    std::string session_owner_id;
    std::uint64_t session_owner_lease_generation = 0;
    //  Session-Actor binding §3: MeshName and MeshNode resolved once at bind.
    std::string mesh_name;
    std::weak_ptr<mesh_node_runtime_t> mesh_node;
    std::weak_ptr<runtime::stateful::stream_session_registry_t> session_registry;

    bool is_same_physical_session (const actor_bound_session_route_t &other) const
    {
        return node_rid == other.node_rid && node_generation == other.node_generation
               && session_rid == other.session_rid;
    }

    bool is_same_session_binding (const actor_bound_session_route_t &other) const
    {
        return is_same_physical_session (other) && binding_generation == other.binding_generation;
    }

    friend bool operator== (const actor_bound_session_route_t &lhs,
                            const actor_bound_session_route_t &rhs)
    {
        return lhs.node_rid == rhs.node_rid && lhs.session_rid == rhs.session_rid
               && lhs.object_generation == rhs.object_generation
               && lhs.node_generation == rhs.node_generation
               && lhs.authority_owner_generation == rhs.authority_owner_generation
               && lhs.owner_lease_generation == rhs.owner_lease_generation
               && lhs.binding_generation == rhs.binding_generation
               && lhs.binding_token == rhs.binding_token
               && lhs.session_sequence == rhs.session_sequence
               && lhs.session_sequence_baseline_unknown == rhs.session_sequence_baseline_unknown
               && lhs.session_owner_id == rhs.session_owner_id
               && lhs.session_owner_lease_generation == rhs.session_owner_lease_generation
               && lhs.mesh_name == rhs.mesh_name;
    }
};

struct actor_bound_session_transition_t
{
    std::optional<actor_bound_session_route_t> current;
    std::optional<actor_bound_session_route_t> previous;
    bool changed = false;
};

using bound_session_reliable_sink_t =
  std::function<task_t<void> (std::string, stream_codec_t, const zlink::message_t &)>;
using bound_session_native_sink_t =
  std::function<task_t<void> (std::string,
                              stream_codec_t,
                              const zlink::message_t &,
                              std::optional<std::uint8_t>,
                              runtime::stateful::stream_push_diagnostics_t *)>;

class bound_session_sink_t
{
  public:
    explicit bound_session_sink_t (bound_session_reliable_sink_t sink) : _sink (std::move (sink)) {}
    explicit bound_session_sink_t (bound_session_native_sink_t sink) : _sink (std::move (sink)) {}

    bool is_native () const { return std::holds_alternative<bound_session_native_sink_t> (_sink); }

    task_t<void> operator() (std::string name,
                             stream_codec_t codec,
                             const zlink::message_t &payload,
                             std::optional<std::uint8_t> channel,
                             runtime::stateful::stream_push_diagnostics_t *push_diagnostics) const
    {
        if (const auto *reliable = std::get_if<bound_session_reliable_sink_t> (&_sink)) {
            if (channel)
                return task_t<void> (
                  result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                           "actor bound Session sink only supports reliable push"));
            return (*reliable) (std::move (name), codec, payload);
        }
        return std::get<bound_session_native_sink_t> (_sink) (std::move (name), codec, payload,
                                                              channel, push_diagnostics);
    }

  private:
    std::variant<bound_session_reliable_sink_t, bound_session_native_sink_t> _sink;
};

using bound_session_replacement_handler_t =
  std::function<bool (const runtime::protocol::bound_session_replaced_t &, std::string_view)>;

struct actor_record_t
{
    actor_ref_t ref;
    bool bound = false;
    std::shared_ptr<task_completion_source_t<void>> disconnected;
    stream_codec_t bound_session_codec = stream_codec_t::message_pack;
    bool bound_session_stream_sink = false;
    std::optional<zlink::message_t> create_payload;
    std::optional<actor_bound_session_route_t> bound_session_route;
    std::string binding_session_id;
    std::uint64_t binding_token = 0;
    std::uint64_t source_binding_generation = 0;
    std::optional<zlink::routing_id_t> source_session_rid;
    std::uint64_t next_session_relay_sequence = 1;
    std::uint16_t actor_slot = 0;
    std::optional<stream_t> bound_stream;
    std::weak_ptr<session_actor_binding_context_t> binding_context;
};

struct actor_session_binding_snapshot_t
{
    std::optional<actor_record_t> record;
    std::shared_ptr<bound_session_sink_t> sink;
};

struct provisional_session_binding_t
{
    // A published Gateway binding and the Session context can have different
    // predecessors, since context reservation happens before publication.
    std::optional<actor_session_binding_snapshot_t> previous;
    std::uint64_t successor = 0;
    std::uint64_t previous_context_token = 0;
    std::optional<std::weak_ptr<stream_state_t>> previous_context_stream;
    bool previous_context_ready = false;
    std::uint64_t context_successor = 0;
};

class session_actor_binding_context_t
{
  public:
    bool settle_binding_on_lane (actor_gateway_state_t &state,
                                 const std::string &actor_id,
                                 std::uint64_t token,
                                 provisional_session_binding_t &binding,
                                 bool committed);

    std::optional<stream_t> stream;
    std::shared_ptr<stream_state_t> stream_state;
    std::string session_id;
    stream_codec_t codec = stream_codec_t::message_pack;
    std::map<std::string, std::uint64_t> actor_tokens;
    std::set<std::string> ready_actors;
    std::map<std::string, std::weak_ptr<stream_state_t>> actor_streams;
    std::function<request_task_t<void> (
      actor_ref_t, std::uint64_t, std::uint16_t, std::function<void ()>)>
      native_binder;
    std::function<std::optional<runtime::stateful::stream_binding_t> (const actor_ref_t &,
                                                                      std::uint64_t)>
      disconnect_snapshot;
    std::function<task_t<void> (runtime::stateful::stream_binding_t)> disconnect_cleanup;
    // Physical close seals client egress before the accepted Session turns settle.
    std::chrono::steady_clock::time_point disconnect_deadline =
      std::chrono::steady_clock::time_point::max ();
    bool transport_closed = false;
    bool relay_deadline_elapsed = false;
    std::uint32_t next_actor_slot = 1;
};

enum class bound_session_stop_reason_t
{
    binding_lost,
    shutdown
};

class session_actor_manager_access_t
{
  public:
    static void attach (session_actor_manager_t &manager, stream_t stream);
    static void set_codec (session_actor_manager_t &manager, stream_codec_t codec);
    static void bind_native (
      session_actor_manager_t &manager,
      std::function<request_task_t<void> (actor_ref_t, std::uint64_t, std::uint16_t)> binder);
    static void
    bind_native (session_actor_manager_t &manager,
                 std::function<request_task_t<void> (
                   actor_ref_t, std::uint64_t, std::uint16_t, std::function<void ()>)> binder);
    static void bind_native (session_actor_manager_t &manager,
                             std::function<task_t<void> (actor_ref_t, std::uint64_t)> binder);
    static std::optional<session_actor_t>
    find_slot (session_actor_manager_t &manager,
               std::uint16_t actor_slot,
               std::optional<std::uint16_t> generation = std::nullopt);
    static task_t<void> submit_terminal (
      const stream_t &stream,
      const stream_header_t &header,
      const zlink::message_t &payload,
      const std::function<task_t<void> (const stream_header_t &, const zlink::message_t &)>
        &submit);
    static bool close_egress (session_actor_manager_t &manager,
                              bound_session_stop_reason_t reason,
                              std::chrono::steady_clock::time_point deadline);
    static void expire_relays (session_actor_manager_t &manager);
    static void disconnect (
      session_actor_manager_t &manager,
      bound_session_stop_reason_t reason = bound_session_stop_reason_t::binding_lost) noexcept;
    static task_t<void> disconnect_async (
      session_actor_manager_t &manager,
      bound_session_stop_reason_t reason,
      std::function<std::vector<runtime::stateful::stream_binding_t> ()> close = {});
    static void bind_disconnect (
      session_actor_manager_t &manager,
      std::function<std::optional<runtime::stateful::stream_binding_t> (const actor_ref_t &,
                                                                        std::uint64_t)> snapshot,
      std::function<task_t<void> (runtime::stateful::stream_binding_t)> cleanup);

  private:
    static std::optional<session_actor_t> find_slot_on_lane (session_actor_manager_t &manager,
                                                             std::uint16_t actor_slot);
};

struct relayed_frame_t
{
    actor_ref_t actor;
    stream_header_t header;
    zlink::message_t payload;
};

class actor_gateway_state_t
{
  public:
    template <typename Work> decltype (auto) sync (Work &&work) const
    {
        return lane
          .run ([work = std::forward<Work> (work)] () mutable -> decltype (auto) {
              return std::invoke (work);
          })
          .get ();
    }

    using create_dispatcher_t = std::function<result_t<actor_ref_t> (
      std::string, std::string, const std::optional<zlink::message_t> &)>;
    using join_spot_dispatcher_t =
      std::function<task_t<actor_join_reply_t> (const actor_ref_t &,
                                                spot_id_t,
                                                const zlink::message_t &,
                                                std::string,
                                                std::chrono::steady_clock::time_point)>;
    using join_entry_spot_dispatcher_t =
      std::function<task_t<actor_join_reply_t> (const actor_ref_t &,
                                                const zlink::message_t &,
                                                std::string,
                                                std::chrono::steady_clock::time_point,
                                                bool)>;
    using relay_dispatcher_t = std::function<request_task_t<std::optional<zlink::message_t>> (
      const actor_ref_t &,
      actor_context_t,
      const stream_header_t &,
      const zlink::message_t &,
      std::optional<bound_session_relay_source_t>,
      std::chrono::milliseconds)>;
    using disconnect_dispatcher_t = std::function<task_t<void> (
      const actor_ref_t &, const std::optional<runtime::stateful::stream_binding_t> &)>;
    using bound_session_registrar_t = std::function<result_t<void> (const actor_ref_t &)>;
    using bound_session_sender_t =
      std::function<task_t<result_t<void>> (const actor_ref_t &,
                                            const actor_bound_session_route_t &,
                                            const stream_header_t &,
                                            const zlink::message_t &,
                                            std::optional<std::uint8_t>)>;
    using membership_query_t = std::function<std::optional<spot_id_t> (const actor_ref_t &)>;
    using bound_session_cleanup_query_t =
      std::function<std::optional<result_t<void>> (const actor_ref_t &)>;
    using join_barrier_reserver_t =
      std::function<result_t<std::shared_ptr<deferred_barrier_t>> (const actor_ref_t &)>;

    using bound_session_close_submit_t =
      std::function<bool (std::function<task_t<bool> ()>, std::function<void (result_t<void>)>)>;
    using bound_session_closer_t = std::function<task_t<void> (
      actor_ref_t, actor_bound_session_route_t, bound_session_close_submit_t)>;
    using bound_session_unbinder_t =
      std::function<task_t<bool> (actor_ref_t, actor_bound_session_route_t)>;

    struct pending_session_relay_t
    {
        std::function<task_t<void> ()> dispatch;
        std::shared_ptr<task_completion_source_t<void>> completion;
        std::string packet_name;
    };

    struct pending_bound_session_send_t
    {
        using dispatch_t =
          std::function<task_t<result_t<void>> (std::shared_ptr<actor_gateway_state_t>)>;
        dispatch_t dispatch;
        std::function<void (result_t<void>)> completion;
        enum class dispatch_mode_t
        {
            pipelined,
            barrier,
            blocking
        };
        dispatch_mode_t mode = dispatch_mode_t::blocking;
        std::shared_ptr<task_t<result_t<void>>> running;
        bool preserve_on_binding_change = false;
    };

    struct bound_session_send_queue_key_t
    {
        std::string actor_id;
        std::string node_rid;
        std::optional<std::string> session_rid;
        std::uint64_t binding_generation = 0;
        std::uint64_t binding_token = 0;
        bool remote = false;
        std::optional<std::uint8_t> channel = std::nullopt;

        bool operator< (const bound_session_send_queue_key_t &other) const
        {
            return std::tie (actor_id, node_rid, session_rid, binding_generation, binding_token,
                             remote, channel)
                   < std::tie (other.actor_id, other.node_rid, other.session_rid,
                               other.binding_generation, other.binding_token, other.remote,
                               other.channel);
        }
    };

    struct bound_session_send_queue_t
    {
        std::deque<std::shared_ptr<pending_bound_session_send_t>> entries;
        std::uint64_t suspended_by = 0;
        const void *drainer = nullptr;
        bool ended = false;
    };

    using bound_session_send_queues_t =
      std::map<bound_session_send_queue_key_t, bound_session_send_queue_t>;

    ~actor_gateway_state_t ();
    void take_bound_session_sends_on_lane (const std::string &actor_id,
                                           bound_session_send_queues_t &cancelled,
                                           bool keep_suspended = false);
    void suspend_bound_session_sends_on_lane (const std::string &actor_id,
                                              std::uint64_t binding_token);
    static void
    settle_bound_session_replacement (const std::shared_ptr<actor_gateway_state_t> &state,
                                      session_actor_binding_context_t &context,
                                      const std::string &actor_id,
                                      const std::string &session_id,
                                      std::uint64_t binding_token,
                                      bool committed);
    static void finish_bound_session_sends (
      const bound_session_send_queues_t &queues,
      bound_session_stop_reason_t reason = bound_session_stop_reason_t::binding_lost);
    static result_t<void>
    drain_bound_session_sends (const std::shared_ptr<actor_gateway_state_t> &state,
                               const bound_session_send_queue_key_t &queue_key);
    static bound_session_send_queue_key_t
    bound_session_send_queue_key (const std::string &actor_id, const actor_record_t &record);

    mutable runtime::state_lane_t lane;
    std::map<std::string, actor_record_t> actors_by_id;
    std::map<std::string, std::shared_ptr<bound_session_sink_t>> bound_session_sinks;
    std::map<std::string, std::vector<std::shared_ptr<bound_session_replacement_handler_t>>>
      bound_session_replacement_handlers;
    std::vector<relayed_frame_t> relayed_frames;
    std::map<std::string, std::deque<pending_session_relay_t>> pending_session_relays;
    std::set<std::string> active_session_relays;
    bound_session_send_queues_t pending_bound_session_sends;
    bool bound_session_sends_stopped = false;
    std::map<std::string, std::weak_ptr<bound_session_delivery_fence_t>>
      join_completion_delivery_fences;
    create_dispatcher_t create_dispatcher;
    join_spot_dispatcher_t join_spot_dispatcher;
    join_entry_spot_dispatcher_t join_entry_spot_dispatcher;
    relay_dispatcher_t relay_dispatcher;
    bool offload_session_relay = false;
    disconnect_dispatcher_t disconnect_dispatcher;
    bound_session_registrar_t bound_session_registrar;
    bound_session_sender_t bound_session_sender;
    bound_session_closer_t bound_session_closer;
    bound_session_unbinder_t bound_session_unbinder;
    membership_query_t membership_query;
    bound_session_cleanup_query_t bound_session_cleanup_query;
    join_barrier_reserver_t join_barrier_reserver;
    serializer_registry_t *serializers = nullptr;
    dispatch_options_t dispatch;
    std::uint64_t next_binding_token = 1;
    std::map<std::uint64_t, provisional_session_binding_t> provisional_session_bindings;
};

template <typename BuildResult>
void trace_detached_bound_session_send_stage (const std::shared_ptr<actor_gateway_state_t> &state,
                                              std::string_view actor_id,
                                              std::string_view stage,
                                              BuildResult &&build_result,
                                              const zlink::routing_id_t *session_rid,
                                              const std::string *session_rid_hex)
{
    if (message_flow_tracer_t (state->dispatch).enabled (message_flow_log_mode_t::detailed)) {
        message_flow_tracer_t (state->dispatch)
          .trace (message_flow_log_mode_t::detailed, message_flow_outcome_t::admitted, [&] {
              auto event = message_flow_event_t{
                message_flow_outcome_t::admitted, dispatch_error_surface_t::stream_session,
                dispatch_message_kind_t::send, std::string ("bound_session_push")};
              event.actor_id = std::string (actor_id);
              if (session_rid)
                  event.stream_session_id = session_rid->to_hex ();
              else if (session_rid_hex)
                  event.stream_session_id = *session_rid_hex;
              event.detail_stage = std::string (stage);
              auto result = std::string (std::invoke (std::forward<BuildResult> (build_result)));
              if (!result.empty ())
                  event.detail_result = std::move (result);
              return event;
          });
    }
}

struct prepared_session_stream_t
{
    actor_session_binding_snapshot_t previous;
    std::optional<actor_ref_t> actor;
    actor_gateway_state_t::bound_session_registrar_t registrar;
};

class actor_gateway_runtime_t
{
  public:
    static prepared_session_stream_t
    prepare_session_stream_on_lane (const std::shared_ptr<actor_gateway_state_t> &state,
                                    const std::string &actor_id,
                                    stream_t stream,
                                    stream_codec_t codec,
                                    const std::string &session_id,
                                    std::uint64_t binding_token,
                                    const std::optional<actor_ref_t> &actor_ref,
                                    std::uint16_t actor_slot,
                                    actor_gateway_state_t::bound_session_send_queues_t &cancelled);

    actor_gateway_runtime_t ();
    explicit actor_gateway_runtime_t (std::shared_ptr<actor_gateway_state_t> state);

    std::weak_ptr<actor_gateway_state_t> weak_state () const noexcept { return _state; }

    session_actor_manager_t manager () const;
    std::vector<relayed_frame_t> relayed_frames () const;
    task_t<std::optional<actor_bound_session_route_t>>
    bound_session_route_async (actor_ref_t actor_ref) const;
    std::optional<actor_bound_session_route_t>
    resolve_bound_session_push_route (const actor_ref_t &actor_ref,
                                      const actor_bound_session_route_t &staged_route) const;
    std::optional<runtime::protocol::request_source_fence_t>
    match_bound_session_send_source (const std::string &actor_id,
                                     std::uint64_t actor_object_generation,
                                     const std::vector<std::uint8_t> &source_node_routing_id,
                                     std::uint64_t source_node_generation,
                                     const std::vector<std::uint8_t> &source_session_routing_id,
                                     std::uint64_t source_binding_generation) const;
    bool actor_bound (std::string actor_id) const;
    bool actor_disconnected (std::string actor_id) const;
    actor_context_t actor_context (const actor_ref_t &actor_ref,
                                   std::uint64_t source_binding_generation = 0) const;
    bool same_context_source_fence (const actor_context_t &left,
                                    const actor_context_t &right) const noexcept;
    result_t<void> update_actor_ref (const actor_ref_t &actor_ref);
    result_t<void> destroy_actor (const actor_ref_t &actor_ref);
    task_t<result_t<void>> destroy_actor_async (actor_ref_t actor_ref,
                                                std::optional<std::uint64_t> owner = std::nullopt,
                                                bool emit_bound_session_unbound = true);
    static task_t<void> submit_actor_unbound_packet (stream_t stream, std::uint16_t actor_slot);
    static actor_session_binding_snapshot_t bind_session_stream_owned (
      const std::shared_ptr<actor_gateway_state_t> &state,
      const std::string &actor_id,
      stream_t stream,
      stream_codec_t codec,
      const std::string &session_id,
      std::uint64_t binding_token,
      const std::optional<actor_ref_t> &actor_ref,
      std::uint16_t actor_slot,
      const std::function<void ()> &publish,
      actor_gateway_state_t::bound_session_send_queues_t *cancelled = nullptr,
      std::weak_ptr<session_actor_binding_context_t> binding_context = {});
    actor_session_binding_snapshot_t
    bind_session_stream (std::string actor_id,
                         stream_t stream,
                         stream_codec_t codec = stream_codec_t::message_pack,
                         std::string session_id = {},
                         std::uint64_t binding_token = 0,
                         std::optional<actor_ref_t> actor_ref = std::nullopt,
                         std::uint16_t actor_slot = 0);
    result_t<void>
    bind_session_route (actor_ref_t actor_ref,
                        std::shared_ptr<runtime::host::public_host_runtime_t> node,
                        serializer_registry_t &serializers,
                        std::string route_channel_name,
                        zlink::routing_id_t target_node_rid,
                        stream_codec_t codec = stream_codec_t::message_pack,
                        bool replace_existing = true,
                        std::optional<zlink::routing_id_t> session_rid = std::nullopt);
    result_t<void> bind_session_sink (
      actor_ref_t actor_ref,
      std::function<task_t<void> (std::string, stream_codec_t, const zlink::message_t &)> sink,
      stream_codec_t codec = stream_codec_t::message_pack,
      bool replace_existing = true);
    result_t<void> bind_session_route (
      actor_ref_t actor_ref,
      std::function<task_t<void> (std::string, stream_codec_t, const zlink::message_t &)> sink,
      actor_bound_session_route_t route,
      stream_codec_t codec = stream_codec_t::message_pack,
      bool replace_existing = true);
    result_t<actor_bound_session_transition_t> replace_session_route (
      actor_ref_t actor_ref,
      bound_session_reliable_sink_t sink,
      actor_bound_session_route_t route,
      stream_codec_t codec = stream_codec_t::message_pack,
      std::function<bool (const actor_bound_session_route_t &)> before_publish = {});
    result_t<actor_bound_session_transition_t> replace_session_route (
      actor_ref_t actor_ref,
      bound_session_native_sink_t sink,
      actor_bound_session_route_t route,
      stream_codec_t codec,
      std::function<bool (const actor_bound_session_route_t &)> before_publish);
    result_t<void> record_bound_session_route (
      const actor_ref_t &actor_ref,
      zlink::routing_id_t node_rid,
      std::weak_ptr<runtime::stateful::stream_session_registry_t> session_registry,
      std::optional<zlink::routing_id_t> session_rid = std::nullopt,
      std::uint64_t node_generation = 0,
      std::uint64_t authority_owner_generation = 0,
      std::uint64_t owner_lease_generation = 0,
      std::uint64_t binding_generation = 0,
      std::uint64_t binding_token = 0,
      std::uint64_t session_sequence = 0,
      bool session_sequence_baseline_unknown = false,
      std::string session_owner_id = {},
      std::uint64_t session_owner_lease_generation = 0);
    result_t<actor_bound_session_transition_t>
    record_bound_session_route_transition (const actor_ref_t &actor_ref,
                                           actor_bound_session_route_t route,
                                           std::function<void ()> publish = {});
    std::function<bool ()>
    reserve_bound_session_reply (const std::string &actor_id,
                                 std::uint64_t object_generation,
                                 const zlink::routing_id_t &session_rid,
                                 std::uint64_t binding_generation,
                                 std::function<void ()> on_admission = {}) const;
    std::function<bool ()>
    reserve_relocation_reply (const std::string &actor_id,
                              std::uint64_t object_generation,
                              const zlink::routing_id_t &session_rid,
                              std::uint64_t binding_generation,
                              std::function<void ()> on_admission = {}) const;
    bool enqueue_bound_session_reply (
      const std::string &actor_id,
      const std::vector<std::uint8_t> &session_owner_rid,
      const zlink::routing_id_t &session_rid,
      std::uint64_t binding_generation,
      std::uint64_t binding_token,
      std::function<task_t<result_t<void>> (std::vector<std::uint8_t>)> send_reply,
      std::function<void (result_t<void>)> on_complete) const;
    result_t<void> record_session_relay_source (const actor_ref_t &actor_ref,
                                                zlink::routing_id_t session_rid,
                                                std::uint64_t binding_generation);
    result_t<void> admit_session_relay (const actor_ref_t &actor_ref,
                                        const zlink::routing_id_t *direct_source_node_rid,
                                        const zlink::routing_id_t &session_rid,
                                        std::uint64_t binding_generation,
                                        std::uint64_t session_sequence);
    result_t<actor_context_t> admit_session_relay_context (
      const actor_ref_t &actor_ref,
      const zlink::routing_id_t *direct_source_node_rid,
      const zlink::routing_id_t &session_rid,
      std::uint64_t binding_generation,
      std::uint64_t session_sequence,
      const runtime::protocol::actor_route_fence_t *target = nullptr,
      runtime::admitted_bound_session_reply_target_t *reply_target = nullptr);
    result_t<void> retire_bound_session_route (const actor_ref_t &actor_ref,
                                               const zlink::routing_id_t &session_owner_node,
                                               std::uint64_t session_owner_generation,
                                               const zlink::routing_id_t &session_rid,
                                               std::uint64_t retired_binding_generation);
    bool
    commit_session_relocation_route (const runtime::protocol::session_relocation_route_t &route,
                                     const runtime::stateful::stream_binding_t &previous,
                                     const runtime::stateful::stream_binding_t &target);
    bool prepare_session_relocation_target_route (
      const runtime::protocol::session_relocation_route_t &route,
      std::uint64_t target_owner_lease_generation,
      std::string mesh_name,
      std::weak_ptr<mesh_node_runtime_t> mesh_node);
    void stop_bound_session_sends ();
    void unbind_session_stream (
      std::string actor_id,
      std::string session_id = {},
      std::uint64_t binding_token = 0,
      bound_session_stop_reason_t reason = bound_session_stop_reason_t::binding_lost);
    void restore_session_stream (std::string actor_id,
                                 const std::string &session_id,
                                 std::uint64_t binding_token,
                                 actor_session_binding_snapshot_t snapshot);
    result_t<void>
    dispatch_bound_session_send (const actor_ref_t &actor_ref,
                                 std::string packet_name,
                                 stream_codec_t codec,
                                 const zlink::message_t &payload,
                                 std::optional<std::uint8_t> channel = std::nullopt) const;
    task_t<void> submit_session_owner_push (
      const runtime::stateful::stream_binding_t &binding,
      std::string packet_name,
      stream_codec_t codec,
      const zlink::message_t &payload,
      std::optional<std::uint8_t> channel,
      runtime::stateful::stream_push_diagnostics_t *push_diagnostics = nullptr) const;
    task_t<void>
    submit_session_owner_unbound (const runtime::stateful::stream_binding_t &binding) const;
    std::shared_ptr<bound_session_replacement_handler_t>
    register_bound_session_replacement_handler (const zlink::routing_id_t &session_rid,
                                                bound_session_replacement_handler_t handler);
    void unregister_bound_session_replacement_handler (
      const zlink::routing_id_t &session_rid,
      const std::shared_ptr<bound_session_replacement_handler_t> &handler);
    bool
    dispatch_bound_session_replaced (const runtime::protocol::bound_session_replaced_t &replacement,
                                     std::string_view receiving_mesh_name) const;
    void on_join_spot (actor_gateway_state_t::join_spot_dispatcher_t dispatcher);
    void on_create (actor_gateway_state_t::create_dispatcher_t dispatcher);
    void on_join_entry_spot (actor_gateway_state_t::join_entry_spot_dispatcher_t dispatcher);
    void on_relay (actor_gateway_state_t::relay_dispatcher_t dispatcher);
    void offload_session_relay (bool enabled = true);
    void on_membership (actor_gateway_state_t::membership_query_t query);
    void
    bind_bound_session_cleanup_query (actor_gateway_state_t::bound_session_cleanup_query_t query);
    void on_join_barrier (actor_gateway_state_t::join_barrier_reserver_t reserver);
    void on_disconnect (actor_gateway_state_t::disconnect_dispatcher_t dispatcher);
    void on_bound_session (actor_gateway_state_t::bound_session_registrar_t registrar);
    void on_bound_session_close (actor_gateway_state_t::bound_session_closer_t close);
    void on_bound_session_unbound (actor_gateway_state_t::bound_session_unbinder_t unbind);
    void on_bound_session_send (actor_gateway_state_t::bound_session_sender_t sender);
    std::shared_ptr<bound_session_delivery_fence_t>
    begin_join_completion_delivery_fence (const actor_ref_t &actor_ref);
    void settle_join_completion_delivery_fence (
      const actor_ref_t &actor_ref,
      const std::shared_ptr<bound_session_delivery_fence_t> &fence,
      result_t<void> callback_result,
      std::function<void (result_t<void>)> settled);
    bool trace_bound_session_send_stage_enabled () const;
    template <typename BuildResult>
    void trace_bound_session_send_stage (std::string_view actor_id,
                                         std::string_view stage,
                                         BuildResult &&build_result,
                                         const zlink::routing_id_t *session_rid) const
    {
        trace_detached_bound_session_send_stage (
          _state, actor_id, stage, std::forward<BuildResult> (build_result), session_rid, nullptr);
    }
    void bind_serializers (serializer_registry_t &serializers);
    void set_dispatch (dispatch_options_t options);

  private:
    result_t<void> destroy_actor_on_lane (
      const actor_ref_t &actor_ref,
      actor_gateway_state_t::bound_session_send_queues_t &cancelled,
      std::optional<actor_gateway_state_t::bound_session_send_queue_key_t> &drain_queue,
      std::optional<std::uint64_t> owner = std::nullopt,
      bool emit_bound_session_unbound = true);
    std::shared_ptr<actor_gateway_state_t> _state;
};

} // namespace zlink::framework::detail
