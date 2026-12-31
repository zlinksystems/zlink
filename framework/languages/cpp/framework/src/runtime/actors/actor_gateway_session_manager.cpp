/* SPDX-License-Identifier: Elastic-2.0 */

#include "actor_gateway_routes_internal.hpp"
#include "actor_ref_access.hpp"

#include <boost/asio/steady_timer.hpp>

#include "runtime/streams/connect_token_verification.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/streams/stream_header_codec.hpp"

#include "runtime/messaging/failure_origin_wire.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include <nlohmann/json.hpp>
#include <algorithm>
#include <atomic>
#include <cassert>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace zlink::framework
{

using detail::stream_header_flags_t;
using detail::stream_header_t;
using detail::stream_message_kind_t;

using namespace actor_gateway_detail;

namespace
{

std::string failure_text (const result_t<void> &terminal)
{
    return terminal.error () ? terminal.error ()->what () : "unknown failure";
}

//  The client must learn the Actor slot (`$zlink.actor.bound`) and its generation
//  (`$zlink.actor.generation`) before the binding is usable. When either write fails the binding
//  ends through the one disconnect path a closed Session uses: the owner's disconnect dispatch
//  runs once, then the binding is unbound and `$zlink.actor.unbound` is sent. Ending it with the
//  unbind alone would mark the Actor disconnected and the later Session close would find nothing
//  to dispatch.
void observe_binding_notification (const std::shared_ptr<detail::actor_gateway_state_t> &state,
                                   std::string actor_id,
                                   std::function<task_t<void> ()> disconnect,
                                   task_t<void> task)
{
    auto running = std::make_shared<task_t<void>> (std::move (task));
    detail::observe_task_terminal (
      *running, [running, state, actor_id = std::move (actor_id),
                 disconnect = std::move (disconnect)] (const result_t<void> &terminal) {
          if (terminal)
              return;
          trace_detached_bound_session_send_failure (
            state, actor_id, "binding_notification_failed=" + failure_text (terminal),
            message_flow_reason_t::target_closed, nullptr, nullptr);
          auto disconnecting = std::make_shared<task_t<void>> (disconnect ());
          detail::observe_task_terminal (
            *disconnecting, [disconnecting, state, actor_id] (const result_t<void> &disconnected) {
                if (!disconnected)
                    trace_detached_bound_session_send_failure (
                      state, actor_id,
                      "binding_notification_disconnect_failed=" + failure_text (disconnected),
                      message_flow_reason_t::target_closed, nullptr, nullptr);
            });
      });
}

} // namespace

session_actor_manager_t::session_actor_manager_t () :
    _state (std::make_shared<detail::actor_gateway_state_t> ()),
    _binding_context (std::make_shared<detail::session_actor_binding_context_t> ())
{
}

session_actor_manager_t::session_actor_manager_t (
  std::shared_ptr<detail::actor_gateway_state_t> state) :
    _state (std::move (state)),
    _binding_context (std::make_shared<detail::session_actor_binding_context_t> ())
{
}

session_actor_manager_t::~session_actor_manager_t () = default;
session_actor_manager_t::session_actor_manager_t (session_actor_manager_t &&) noexcept = default;
session_actor_manager_t &
session_actor_manager_t::operator= (session_actor_manager_t &&) noexcept = default;

result_t<session_actor_t> session_actor_manager_t::create (std::string actor_type,
                                                           std::string actor_id)
{
    return create_erased (std::move (actor_type), std::move (actor_id), std::nullopt);
}

result_t<session_actor_t> session_actor_manager_t::create (std::string actor_type,
                                                           std::string actor_id,
                                                           const zlink::message_t &request)
{
    require_valid_raw_message (request);
    return create_erased (std::move (actor_type), std::move (actor_id), request);
}

result_t<session_actor_t> session_actor_manager_t::create (std::string actor_type,
                                                           std::string actor_id,
                                                           const message_t &request)
{
    if (!_state || !_state->serializers) {
        return result_t<session_actor_t>::failure (framework_error_kind_t::protocol_error,
                                                   "actor create requires a serializer registry");
    }
    try {
        return create_erased (std::move (actor_type), std::move (actor_id),
                              detail::message_to_raw (request, *_state->serializers));
    }
    catch (const framework_exception_t &) {
        return detail::result_access_t::failure<session_actor_t> (std::current_exception ());
    }
}

result_t<session_actor_t> session_actor_manager_t::create_erased (
  std::string actor_type, std::string actor_id, std::optional<zlink::message_t> request)
{
    if (actor_type.empty () || actor_id.empty ()) {
        return result_t<session_actor_t>::failure (framework_error_kind_t::protocol_error,
                                                   "actor type and id are required");
    }
    detail::actor_gateway_state_t::create_dispatcher_t dispatcher;
    const auto existing = _state->sync ([&] () -> std::optional<result_t<session_actor_t>> {
        if (_state->actors_by_id.find (actor_id) != _state->actors_by_id.end ()) {
            return result_t<session_actor_t>::failure (framework_error_kind_t::already_exists,
                                                       "actor already exists");
        }
        dispatcher = _state->create_dispatcher;
        return std::nullopt;
    });
    if (existing)
        return std::move (*existing);
    std::optional<actor_ref_t> ref;
    if (dispatcher) {
        auto created = dispatcher (actor_type, actor_id, request);
        if (!created) {
            return detail::propagate_failure<session_actor_t> (created, "Actor creation failed");
        }
        ref = created.value ();
    } else {
        ref = ::zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (std::string (detail::local_actor_node_placeholder)), actor_type,
          actor_id, 1);
    }
    detail::actor_record_t record{*ref, false, {}};
    record.create_payload = std::move (request);
    const auto inserted = _state->sync ([&] {
        const auto [_, inserted] = _state->actors_by_id.emplace (actor_id, std::move (record));
        return inserted;
    });
    if (!inserted) {
        return result_t<session_actor_t>::failure (framework_error_kind_t::already_exists,
                                                   "actor already exists");
    }
    return result_t<session_actor_t>::success (session_actor_t (_state, *ref));
}

std::vector<session_actor_t> session_actor_manager_t::bound () const
{
    if (!_binding_context)
        return {};
    std::vector<std::pair<std::uint16_t, session_actor_t>> bindings;
    {
        bindings = _state->sync ([&] {
            std::vector<std::pair<std::uint16_t, session_actor_t>> current;
            current.reserve (_binding_context->actor_tokens.size ());
            for (const auto &[actor_id, token] : _binding_context->actor_tokens) {
                if (!_binding_context->ready_actors.contains (actor_id))
                    continue;
                const auto found = _state->actors_by_id.find (actor_id);
                if (found == _state->actors_by_id.end () || !found->second.bound
                    || found->second.disconnected
                    || found->second.binding_session_id != _binding_context->session_id
                    || found->second.binding_token != token)
                    continue;
                current.emplace_back (
                  found->second.actor_slot,
                  session_actor_t (_state, found->second.ref, token, _binding_context));
            }
            return current;
        });
    }
    std::sort (bindings.begin (), bindings.end (),
               [] (const auto &left, const auto &right) { return left.first < right.first; });
    std::vector<session_actor_t> result;
    result.reserve (bindings.size ());
    for (auto &binding : bindings)
        result.push_back (std::move (binding.second));
    return result;
}

std::optional<session_actor_t> session_actor_manager_t::find (std::string actor_id) const
{
    std::uint64_t session_binding_token = 0;
    std::string session_id;
    return _state->sync ([&] () -> std::optional<session_actor_t> {
        if (_binding_context) {
            const auto binding = _binding_context->actor_tokens.find (actor_id);
            if (binding == _binding_context->actor_tokens.end ()
                || !_binding_context->ready_actors.contains (actor_id))
                return std::nullopt;
            session_binding_token = binding->second;
            session_id = _binding_context->session_id;
        }
        const auto found = _state->actors_by_id.find (actor_id);
        if (found == _state->actors_by_id.end () || !found->second.bound
            || found->second.disconnected
            || (session_binding_token != 0
                && (found->second.binding_token != session_binding_token
                    || found->second.binding_session_id != session_id))) {
            return std::nullopt;
        }
        return session_actor_t (_state, found->second.ref,
                                session_binding_token != 0 ? session_binding_token
                                                           : found->second.binding_token,
                                _binding_context);
    });
}

result_t<session_actor_t> session_actor_manager_t::get_or_create (std::string actor_type,
                                                                  std::string actor_id)
{
    return get_or_create_erased (std::move (actor_type), std::move (actor_id), std::nullopt);
}

result_t<session_actor_t> session_actor_manager_t::get_or_create (std::string actor_type,
                                                                  std::string actor_id,
                                                                  const zlink::message_t &request)
{
    require_valid_raw_message (request);
    return get_or_create_erased (std::move (actor_type), std::move (actor_id), request);
}

result_t<session_actor_t> session_actor_manager_t::get_or_create (std::string actor_type,
                                                                  std::string actor_id,
                                                                  const message_t &request)
{
    if (!_state || !_state->serializers) {
        return result_t<session_actor_t>::failure (
          framework_error_kind_t::protocol_error,
          "actor get or create requires a serializer registry");
    }
    try {
        return get_or_create_erased (std::move (actor_type), std::move (actor_id),
                                     detail::message_to_raw (request, *_state->serializers));
    }
    catch (const framework_exception_t &) {
        return detail::result_access_t::failure<session_actor_t> (std::current_exception ());
    }
}

result_t<session_actor_t> session_actor_manager_t::get_or_create_erased (
  std::string actor_type, std::string actor_id, std::optional<zlink::message_t> request)
{
    std::string current_session_id;
    detail::actor_gateway_state_t::bound_session_send_queues_t cancelled;
    const auto existing = _state->sync ([&] () -> std::optional<result_t<session_actor_t>> {
        if (_binding_context)
            current_session_id = _binding_context->session_id;
        const auto found = _state->actors_by_id.find (actor_id);
        if (found != _state->actors_by_id.end ()) {
            const bool bound_to_other_session =
              found->second.bound && !found->second.binding_session_id.empty ()
              && !current_session_id.empty ()
              && found->second.binding_session_id != current_session_id;
            const auto stored_type =
              ::zlink::framework::detail::actor_ref_access_t::actor_type (found->second.ref);
            if (!stored_type.empty () && stored_type != actor_type) {
                return result_t<session_actor_t>::failure (
                  framework_error_kind_t::type_mismatch,
                  "actor id is already bound to another type");
            }
            if (stored_type.empty ()) {
                found->second.ref =
                  ::zlink::framework::detail::actor_ref_access_t::with_actor_type (
                    found->second.ref, actor_type);
            }
            if (!found->second.disconnected && !bound_to_other_session) {
                return result_t<session_actor_t>::success (session_actor_t (
                  _state, found->second.ref, found->second.binding_token, _binding_context));
            }

            /* A record owned by another session, or a disconnected record,
             * must not supply the new session with an old route snapshot.
             * Re-resolve the Actor through the create dispatcher so the
             * Location Store remains the authority for the current ref. */
            _state->take_bound_session_sends_on_lane (actor_id, cancelled);
            _state->bound_session_sinks.erase (actor_id);
            found->second.bound_session_stream_sink = false;
            found->second.bound_session_route.reset ();
            found->second.binding_session_id.clear ();
            found->second.binding_token = 0;
            _state->actors_by_id.erase (found);
        }
        return std::nullopt;
    });
    detail::actor_gateway_state_t::finish_bound_session_sends (cancelled);
    if (existing)
        return std::move (*existing);
    return create_erased (std::move (actor_type), std::move (actor_id), std::move (request));
}

zlink::message_t session_actor_manager_t::serialize_request (std::type_index request_type,
                                                             const void *request) const
{
    if (!_state || !_state->serializers) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "actor create requires a serializer registry");
    }
    return detail::encoded_payload_to_raw (_state->serializers->serialize (request_type, request));
}

request_call_t<session_actor_t> session_actor_manager_t::bind (actor_ref_t actor_ref)
{
    const auto validation = _state->sync ([&] () -> std::optional<result_t<session_actor_t>> {
        if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
            return result_t<session_actor_t>::failure (framework_error_kind_t::not_found,
                                                       "actor ref is empty");
        }
        auto found = _state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
        if (found != _state->actors_by_id.end ()) {
            if (!actor_types_compatible (found->second.ref, actor_ref)) {
                return result_t<session_actor_t>::failure (
                  framework_error_kind_t::type_mismatch,
                  "actor id is already bound to another type");
            }
            if (actor_ref.object_generation () < found->second.ref.object_generation ()) {
                return result_t<session_actor_t>::failure (
                  framework_error_kind_t::invalid_operation, "actor generation is stale");
            }
            actor_ref = merge_actor_type (actor_ref, found->second.ref);
        }
        return std::nullopt;
    });
    if (validation)
        return request_call_t<session_actor_t> (std::move (*validation));
    return request_call_t<session_actor_t> (
      "BindSessionActor",
      [manager = *this, actor_ref] (const std::string &, std::chrono::milliseconds,
                                    const request_call_t<session_actor_t>::metadata_map_t &) mutable
      -> request_task_t<session_actor_t> {
          return manager.bind_current_session (actor_ref, false);
      });
}

request_call_t<session_actor_t> session_actor_manager_t::bind_or_get (actor_ref_t actor_ref)
{
    const auto validation = _state->sync ([&] () -> std::optional<result_t<session_actor_t>> {
        if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
            return result_t<session_actor_t>::failure (framework_error_kind_t::not_found,
                                                       "actor ref is empty");
        }
        auto found = _state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
        if (found != _state->actors_by_id.end ()) {
            if (!actor_types_compatible (found->second.ref, actor_ref)) {
                return result_t<session_actor_t>::failure (
                  framework_error_kind_t::type_mismatch,
                  "actor id is already bound to another type");
            }
            actor_ref = merge_actor_type (actor_ref, found->second.ref);
            if (found->second.ref.object_generation () > actor_ref.object_generation ()) {
                actor_ref = found->second.ref;
            }
        }
        return std::nullopt;
    });
    if (validation)
        return request_call_t<session_actor_t> (std::move (*validation));
    return request_call_t<session_actor_t> (
      "BindOrGetSessionActor",
      [manager = *this, actor_ref] (const std::string &, std::chrono::milliseconds,
                                    const request_call_t<session_actor_t>::metadata_map_t &) mutable
      -> request_task_t<session_actor_t> {
          return manager.bind_current_session (actor_ref, true);
      });
}
bool detail::session_actor_binding_context_t::settle_binding_on_lane (
  actor_gateway_state_t &state,
  const std::string &actor_id,
  std::uint64_t token,
  provisional_session_binding_t &binding,
  bool committed)
{
    auto &pending = state.provisional_session_bindings;
    const auto previous = pending.find (binding.previous_context_token);
    if (previous != pending.end () && previous->second.context_successor == token)
        previous->second.context_successor = committed ? 0 : binding.context_successor;

    const auto current = actor_tokens.find (actor_id);
    if (current == actor_tokens.end ())
        return false;
    const auto next = pending.find (binding.context_successor);
    if (next != pending.end ()) {
        auto &successor = next->second;
        if (committed) {
            successor.previous_context_ready = true;
        } else {
            successor.previous_context_token = binding.previous_context_token;
            successor.previous_context_ready = binding.previous_context_ready;
            successor.previous_context_stream = std::move (binding.previous_context_stream);
        }
        return true;
    }
    if (current->second != token)
        return false;
    if (committed) {
        ready_actors.insert (actor_id);
        return true;
    }
    if (binding.previous_context_token != 0)
        current->second = binding.previous_context_token;
    else
        actor_tokens.erase (current);
    if (binding.previous_context_ready)
        ready_actors.insert (actor_id);
    if (binding.previous_context_stream)
        actor_streams.insert_or_assign (actor_id, std::move (*binding.previous_context_stream));
    else
        actor_streams.erase (actor_id);
    return true;
}

request_task_t<session_actor_t>
session_actor_manager_t::bind_current_session (actor_ref_t actor_ref, bool reuse_current)
{
    const auto state = _state;
    const auto binding_context = _binding_context;
    const auto actor_id = std::string (actor_ref.actor_id ().value ());
    bool without_stream = false;
    bool reused = false;
    std::shared_ptr<detail::session_connect_tokens_t> connect_tokens;
    detail::session_connect_tokens_t::reservation_t reservation;
    std::uint64_t token = 0;
    std::uint16_t actor_slot = 0;
    std::optional<stream_t> stream;
    std::string session_id;
    std::function<request_task_t<void> (actor_ref_t, std::uint64_t, std::uint16_t,
                                        std::function<void ()>)>
      native_binder;
    stream_codec_t codec = stream_codec_t::message_pack;
    struct publication_t
    {
        std::optional<task_t<void>> unbound_submitted;
        std::optional<task_t<void>> submitted;
        std::optional<task_t<void>> generation_submitted;
    };
    auto publication = std::make_shared<publication_t> ();
    state->sync ([&] {
        without_stream = !binding_context || !binding_context->stream;
        if (without_stream) {
            auto found = state->actors_by_id.find (actor_id);
            if (found == state->actors_by_id.end ()) {
                state->actors_by_id.emplace (actor_id, detail::actor_record_t{actor_ref, true, {}});
                return;
            }
            if (!actor_types_compatible (found->second.ref, actor_ref))
                throw framework_exception_t (framework_error_kind_t::type_mismatch,
                                             "actor id is already bound to another type");
            if (actor_ref.object_generation () < found->second.ref.object_generation ())
                throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                             "actor generation changed during Session binding");
            found->second.ref = merge_actor_type (actor_ref, found->second.ref);
            found->second.bound = true;
            found->second.disconnected.reset ();
            return;
        }
        connect_tokens = binding_context->stream_state->connect_tokens;
        if (connect_tokens) {
            auto authorization = connect_tokens->authorize_bind ();
            if (!authorization)
                throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                             "Authentication failed.");
            reservation = std::move (*authorization);
        }
        session_id = binding_context->session_id;
        const auto current = binding_context->actor_tokens.find (actor_id);
        const auto bound_stream = binding_context->actor_streams.find (actor_id);
        const auto record = state->actors_by_id.find (actor_id);
        if (current != binding_context->actor_tokens.end ()
            && binding_context->ready_actors.contains (actor_id)
            && bound_stream != binding_context->actor_streams.end ()
            && bound_stream->second.lock () == binding_context->stream_state
            && record != state->actors_by_id.end () && record->second.bound
            && !record->second.disconnected && record->second.binding_session_id == session_id
            && record->second.binding_token == current->second
            && record->second.ref.object_generation () == actor_ref.object_generation ()) {
            token = current->second;
            reused = true;
            return;
        }
        (void) reuse_current;

        if (state->next_binding_token == 0
            || state->next_binding_token == std::numeric_limits<std::uint64_t>::max ())
            throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                         "Session binding generation is exhausted");
        constexpr auto max_slot = std::numeric_limits<std::uint16_t>::max ();
        if (binding_context->next_actor_slot > max_slot)
            throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                         "Session Actor slots are exhausted");
        actor_slot = static_cast<std::uint16_t> (binding_context->next_actor_slot++);
        token = state->next_binding_token++;
        stream = binding_context->stream;
        native_binder = binding_context->native_binder;
        codec = binding_context->codec;
        auto &pending = state->provisional_session_bindings;
        auto &binding = pending.try_emplace (token).first->second;
        if (current != binding_context->actor_tokens.end ()) {
            binding.previous_context_token = current->second;
            if (const auto previous = pending.find (current->second); previous != pending.end ())
                previous->second.context_successor = token;
        }
        binding.previous_context_ready = binding_context->ready_actors.contains (actor_id);
        if (bound_stream != binding_context->actor_streams.end ())
            binding.previous_context_stream = bound_stream->second;
        binding_context->actor_tokens[actor_id] = token;
        binding_context->ready_actors.erase (actor_id);
        binding_context->actor_streams[actor_id] = binding_context->stream_state;
    });
    const auto bound_actor = [&] {
        if (connect_tokens)
            connect_tokens->bound (reservation);
        return session_actor_t (state, actor_ref, token,
                                without_stream ? nullptr : binding_context);
    };
    if (without_stream || reused) {
        co_await detail::request_admitted_t{};
        co_return bound_actor ();
    }
    try {
        auto publish_stream = [state, binding_context, actor_ref, actor_slot, token, actor_id,
                               publication, stream = *stream, codec, session_id] {
            auto &pending = state->provisional_session_bindings;
            const auto attempt = pending.find (token);
            const auto current = binding_context->actor_tokens.find (actor_id);
            if (current == binding_context->actor_tokens.end () || current->second != token
                || attempt == pending.end () || attempt->second.previous) {
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "Session Actor binding publication is stale");
            }
            auto &binding = attempt->second;
            std::uint16_t previous_same_session_slot = 0;
            if (const auto existing = state->actors_by_id.find (actor_id);
                existing != state->actors_by_id.end () && existing->second.bound
                && !existing->second.disconnected
                && existing->second.binding_session_id == session_id
                && existing->second.actor_slot != 0
                && existing->second.ref.object_generation () != actor_ref.object_generation ()) {
                previous_same_session_slot = existing->second.actor_slot;
            }
            binding.previous = detail::actor_gateway_runtime_t::bind_session_stream_owned (
              state, actor_id, stream, codec, session_id, token, actor_ref, actor_slot,
              [stream, actor_slot, actor_id, publication, previous_same_session_slot] () mutable {
                  if (previous_same_session_slot != 0) {
                      publication->unbound_submitted.emplace (
                        detail::actor_gateway_runtime_t::submit_actor_unbound_packet (
                          stream, previous_same_session_slot));
                  }
                  const auto payload =
                    detail::stream_runtime_t::encode_actor_bound_payload (actor_slot, actor_id);
                  stream_header_t header (stream_message_kind_t::control, stream_codec_t::raw,
                                          stream_header_flags_t::none, std::nullopt,
                                          "$zlink.actor.bound", {});
                  publication->submitted.emplace (
                    stream
                      .write_packet_with_header (
                        std::move (header),
                        zlink::message_t::from (std::string (payload.begin (), payload.end ())))
                      .async ());
                  const auto generation =
                    detail::stream_runtime_t::encode_actor_generation_payload (
                      actor_slot, actor_binding_generation);
                  stream_header_t generation_header (
                    stream_message_kind_t::control, stream_codec_t::raw,
                    stream_header_flags_t::none, std::nullopt, "$zlink.actor.generation", {});
                  publication->generation_submitted.emplace (
                    stream
                      .write_packet_with_header (std::move (generation_header),
                                                 zlink::message_t::from (generation))
                      .async ());
              },
              nullptr, binding_context);
            if (binding.previous->record) {
                const auto previous = pending.find (binding.previous->record->binding_token);
                if (previous != pending.end ())
                    previous->second.successor = token;
            }
        };
        if (native_binder)
            co_await detail::request_submission (
              native_binder (actor_ref, token, actor_slot, std::move (publish_stream)));
        else
            state->sync (publish_stream);
        const auto disconnect_binding = [state, actor_ref, token, binding_context] {
            return session_actor_t (state, actor_ref, token, binding_context)
              .notify_disconnected ();
        };
        if (publication->unbound_submitted)
            observe_binding_notification (state, actor_id, disconnect_binding,
                                          std::move (*publication->unbound_submitted));
        if (publication->submitted)
            observe_binding_notification (state, actor_id, disconnect_binding,
                                          std::move (*publication->submitted));
        if (publication->generation_submitted)
            observe_binding_notification (state, actor_id, disconnect_binding,
                                          std::move (*publication->generation_submitted));
        const auto registrar = state->sync ([&] { return state->bound_session_registrar; });
        if (registrar)
            registrar (actor_ref).value ();
        // The Session route is published. Settle the context before signaling local admission.
        detail::actor_gateway_state_t::settle_bound_session_replacement (
          state, *binding_context, actor_id, session_id, token, true);
        co_await detail::request_admitted_t{};
    }
    catch (...) {
        detail::actor_gateway_state_t::settle_bound_session_replacement (
          state, *binding_context, actor_id, session_id, token, false);
        throw;
    }
    co_return bound_actor ();
}

void detail::session_actor_manager_access_t::attach (session_actor_manager_t &manager,
                                                     stream_t stream)
{
    manager._state->sync ([&] {
        stream._state->actors.store (&manager, std::memory_order_release);
        manager._binding_context->session_id = stream.session_id ();
        manager._binding_context->stream_state = stream._state;
        manager._binding_context->stream = std::move (stream);
    });
}

void detail::session_actor_manager_access_t::set_codec (session_actor_manager_t &manager,
                                                        stream_codec_t codec)
{
    manager._state->sync ([&] { manager._binding_context->codec = codec; });
}

void detail::session_actor_manager_access_t::bind_native (
  session_actor_manager_t &manager,
  std::function<request_task_t<void> (actor_ref_t, std::uint64_t, std::uint16_t)> binder)
{
    struct publish_native_binding_t
    {
        static request_task_t<void> run (std::decay_t<decltype (manager._state)> state,
                                         std::shared_ptr<std::decay_t<decltype (binder)>> binder,
                                         actor_ref_t actor,
                                         std::uint64_t generation,
                                         std::uint16_t slot,
                                         std::function<void ()> publish)
        {
            co_await detail::request_submission ((*binder) (std::move (actor), generation, slot));
            state->sync (publish);
        }
    };
    bind_native (
      manager,
      [state = manager._state, binder = std::make_shared<decltype (binder)> (std::move (binder))] (
        actor_ref_t actor, std::uint64_t generation, std::uint16_t slot,
        std::function<void ()> publish) mutable -> request_task_t<void> {
          return publish_native_binding_t::run (state, binder, std::move (actor), generation, slot,
                                                std::move (publish));
      });
}

void detail::session_actor_manager_access_t::bind_native (
  session_actor_manager_t &manager,
  std::function<request_task_t<void> (
    actor_ref_t, std::uint64_t, std::uint16_t, std::function<void ()>)> binder)
{
    manager._state->sync ([&] { manager._binding_context->native_binder = std::move (binder); });
}

void detail::session_actor_manager_access_t::bind_native (
  session_actor_manager_t &manager, std::function<task_t<void> (actor_ref_t, std::uint64_t)> binder)
{
    struct publish_task_binding_t
    {
        static request_task_t<void> run (std::decay_t<decltype (manager._state)> state,
                                         std::shared_ptr<std::decay_t<decltype (binder)>> binder,
                                         actor_ref_t actor,
                                         std::uint64_t generation,
                                         std::function<void ()> publish)
        {
            auto pending = (*binder) (std::move (actor), generation);
            co_await detail::request_admitted_t{};
            co_await pending;
            state->sync (publish);
        }
    };
    bind_native (
      manager,
      [state = manager._state, binder = std::make_shared<decltype (binder)> (std::move (binder))] (
        actor_ref_t actor, std::uint64_t generation, std::uint16_t,
        std::function<void ()> publish) mutable -> request_task_t<void> {
          return publish_task_binding_t::run (state, binder, std::move (actor), generation,
                                              std::move (publish));
      });
}

std::optional<session_actor_t>
detail::session_actor_manager_access_t::find_slot (session_actor_manager_t &manager,
                                                   std::uint16_t actor_slot,
                                                   std::optional<std::uint16_t> generation)
{
    if (actor_slot == 0 || !manager._binding_context)
        return std::nullopt;
    return manager._state->sync ([&] () -> std::optional<session_actor_t> {
        if (generation
            && (!manager._binding_context->stream_state->udp
                || *generation != actor_binding_generation))
            return std::nullopt;
        return find_slot_on_lane (manager, actor_slot);
    });
}

std::optional<session_actor_t>
detail::session_actor_manager_access_t::find_slot_on_lane (session_actor_manager_t &manager,
                                                           std::uint16_t actor_slot)
{
    const auto &session_id = manager._binding_context->session_id;
    const auto &ready_actors = manager._binding_context->ready_actors;
    for (const auto &[_, actor] : manager._state->actors_by_id) {
        if (ready_actors.contains (std::string (actor.ref.actor_id ().value ())) && actor.bound
            && !actor.disconnected && actor.binding_session_id == session_id
            && actor.actor_slot == actor_slot) {
            return session_actor_t (manager._state, actor.ref, actor.binding_token,
                                    manager._binding_context);
        }
    }
    return std::nullopt;
}

task_t<void> detail::session_actor_manager_access_t::submit_terminal (
  const stream_t &stream,
  const stream_header_t &header,
  const zlink::message_t &payload,
  const std::function<task_t<void> (const stream_header_t &, const zlink::message_t &)> &submit)
{
    const auto slot = header.actor_slot ();
    if (!slot
        || (header.kind () != stream_message_kind_t::response
            && header.kind () != stream_message_kind_t::error))
        return submit (header, payload);
    const auto submit_on_lane = [&] (session_actor_manager_t *manager) {
        if (manager && manager->_binding_context && find_slot_on_lane (*manager, *slot))
            return submit (header, payload);
        auto flags = static_cast<stream_header_flags_t> (
          static_cast<std::uint8_t> (header.flags ())
          & ~static_cast<std::uint8_t> (stream_header_flags_t::has_actor_slot));
        stream_header_t session_header (header.kind (), header.codec (), flags,
                                        header.request_seq (), std::string (header.packet_name ()),
                                        header.metadata ());
        if (auto correlation = header.correlation_id ())
            session_header.with_correlation_id (std::string (*correlation));
        if (auto flow = header.flow_id ())
            session_header.with_flow (std::string (*flow), *header.flow_origin ());
        return submit (session_header, payload);
    };
    auto *manager = stream._state->actors.load (std::memory_order_acquire);
    if (!manager)
        return submit_on_lane (nullptr);
    return manager->_state->sync ([&] { return submit_on_lane (manager); });
}

void detail::session_actor_manager_access_t::bind_disconnect (
  session_actor_manager_t &manager,
  std::function<std::optional<runtime::stateful::stream_binding_t> (const actor_ref_t &,
                                                                    std::uint64_t)> snapshot,
  std::function<task_t<void> (runtime::stateful::stream_binding_t)> cleanup,
  std::weak_ptr<runtime::stateful::stream_session_registry_t> registry)
{
    manager._state->sync ([&] {
        manager._binding_context->disconnect_snapshot = std::move (snapshot);
        manager._binding_context->disconnect_cleanup = std::move (cleanup);
        manager._binding_context->stream_state->session_registry = std::move (registry);
    });
}

bool detail::session_actor_manager_access_t::close_egress (
  session_actor_manager_t &manager,
  bound_session_stop_reason_t reason,
  std::chrono::steady_clock::time_point deadline)
{
    const auto context = manager._binding_context;
    if (!context)
        return false;
    const auto state = manager._state;
    actor_gateway_state_t::bound_session_send_queues_t cancelled;
    const bool bound = state->sync ([&] {
        context->disconnect_deadline = deadline;
        context->transport_closed = true;
        for (const auto &[id, token] : context->actor_tokens) {
            const auto actor = state->actors_by_id.find (id);
            if (actor != state->actors_by_id.end () && actor->second.binding_token == token
                && actor->second.binding_session_id == context->session_id)
                state->take_bound_session_sends_on_lane (id, cancelled);
        }
        return !context->actor_tokens.empty ();
    });
    actor_gateway_state_t::finish_bound_session_sends (cancelled, reason);
    return bound;
}

void detail::session_actor_manager_access_t::expire_relays (session_actor_manager_t &manager)
{
    manager._state->sync ([&] {
        auto &context = *manager._binding_context;
        context.relay_deadline_elapsed = true;
        context.disconnect_deadline = std::chrono::steady_clock::now ();
    });
}

void detail::session_actor_manager_access_t::disconnect (
  session_actor_manager_t &manager, bound_session_stop_reason_t reason) noexcept
{
    try {
        auto pending = std::make_shared<task_t<void>> (disconnect_async (manager, reason));
        detail::observe_task_completion (*pending, [pending] (const result_t<void> &) {});
    }
    catch (const std::exception &) {
    }
}

task_t<void> detail::session_actor_manager_access_t::disconnect_async (
  session_actor_manager_t &manager,
  bound_session_stop_reason_t reason,
  std::function<std::vector<runtime::stateful::stream_binding_t> ()> close)
{
    const auto state = manager._state;
    const auto binding_context = manager._binding_context;
    if (!binding_context) {
        co_return;
    }
    std::map<std::string, std::uint64_t> bindings;
    std::string session_id;
    struct issued_disconnect_t
    {
        std::uint16_t slot;
        std::string actor_id;
        std::uint64_t token;
        actor_ref_t actor;
        actor_gateway_state_t::disconnect_dispatcher_t dispatcher;
        std::shared_ptr<task_completion_source_t<void>> terminal;
        bool notify;
    };
    auto due = std::chrono::steady_clock::time_point::max ();
    std::vector<issued_disconnect_t> issued;
    actor_gateway_state_t::bound_session_send_queues_t cancelled;
    issued.reserve (bindings.size ());
    state->sync ([&] {
        due = binding_context->disconnect_deadline;
        bindings = binding_context->actor_tokens;
        binding_context->actor_tokens.clear ();
        binding_context->ready_actors.clear ();
        binding_context->actor_streams.clear ();
        session_id = binding_context->session_id;
        if (binding_context->stream) {
            binding_context->stream->_state->actors.store (nullptr, std::memory_order_release);
        }
        binding_context->stream.reset ();
        binding_context->stream_state.reset ();
        binding_context->native_binder = {};
        binding_context->disconnect_snapshot = {};
        binding_context->disconnect_cleanup = {};

        for (const auto &[actor_id, token] : bindings) {
            const auto found = state->actors_by_id.find (actor_id);
            if (found == state->actors_by_id.end ()
                || found->second.binding_session_id != session_id
                || found->second.binding_token != token)
                continue;
            const bool notify = admit_actor_disconnect (found->second);
            state->take_bound_session_sends_on_lane (actor_id, cancelled);
            issued.push_back ({found->second.actor_slot, actor_id, token, found->second.ref,
                               state->disconnect_dispatcher, found->second.disconnected, notify});
        }
    });
    actor_gateway_state_t::finish_bound_session_sends (cancelled, reason);
    std::sort (issued.begin (), issued.end (), [] (const auto &left, const auto &right) {
        return std::tie (left.slot, left.actor_id, left.token)
               < std::tie (right.slot, right.actor_id, right.token);
    });
    // Source admission precedes canonical removal; a concurrent logical call
    // joins this identity's terminal even after close has removed its binding.
    const auto snapshots = close ? close () : std::vector<runtime::stateful::stream_binding_t>{};
    for (auto &notification : issued) {
        auto &[slot, actor_id, token, actor, dispatcher, terminal, notify] = notification;
        if (!notify)
            continue;
        std::optional<runtime::stateful::stream_binding_t> snapshot;
        const auto canonical =
          std::find_if (snapshots.begin (), snapshots.end (), [&] (const auto &binding) {
              return binding.actor.key == actor_id && binding.binding_generation == token;
          });
        if (canonical != snapshots.end ())
            snapshot = *canonical;
        auto pending =
          std::make_shared<task_t<void>> (complete_session_actor_disconnect_notification (
            state, std::move (dispatcher), std::move (actor), {}, 0, std::move (snapshot)));
        detail::observe_task_completion (
          *pending,
          [terminal, pending] (const result_t<void> &result) { terminal->complete (result); });
    }
    // A notification owns its real terminal and diagnostics until the reply.
    // A physical disconnect only waits for the rest of the original budget.
    for (const auto &notification : issued) {
        if (due == std::chrono::steady_clock::time_point::max ()) {
            (void) co_await runtime::await_result (notification.terminal->task ());
        } else if (std::chrono::steady_clock::now () < due) {
            using timer_t = boost::asio::steady_timer;
            auto gate = std::make_shared<task_completion_source_t<void>> ();
            auto timer = std::make_shared<timer_t> (boost::asio::system_executor{}, due);
            timer->async_wait ([gate, timer] (const boost::system::error_code &) {
                gate->complete (result_t<void>::success ());
            });
            auto terminal = std::make_shared<task_t<void>> (notification.terminal->task ());
            detail::observe_task_completion (
              *terminal, [terminal, timer] (const result_t<void> &) { timer->cancel (); });
            co_await gate->task ();
        }
        detail::actor_gateway_runtime_t (state).unbind_session_stream (
          notification.actor_id, session_id, notification.token, reason);
    }
}

} // namespace zlink::framework
