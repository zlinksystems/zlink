/* SPDX-License-Identifier: Elastic-2.0 */

#include "../utils/available_processor_count.hpp"

#include <zlink/framework/contracts/handlers/handler_registry.hpp>

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

namespace zlink::framework
{

namespace
{

std::mutex &handler_invocation_executor_mutex ()
{
    static std::mutex mutex;
    return mutex;
}

std::shared_ptr<runtime::offload_executor_t> &handler_invocation_executor_ref ()
{
    static std::shared_ptr<runtime::offload_executor_t> executor;
    return executor;
}

handler_dispatch_kind_t dispatch_kind_for (handler_kind_t kind)
{
    switch (kind) {
        case handler_kind_t::request:
            return handler_dispatch_kind_t::channel_request;
        case handler_kind_t::event:
            return handler_dispatch_kind_t::classic_fanout;
        case handler_kind_t::send:
            return handler_dispatch_kind_t::channel_send;
    }
    return handler_dispatch_kind_t::channel_send;
}

bool is_request_dispatch (handler_dispatch_kind_t kind)
{
    return kind == handler_dispatch_kind_t::node_direct_request
           || kind == handler_dispatch_kind_t::channel_request;
}

struct filter_next_state_t
{
    runtime::state_lane_t lane;
    bool called = false;
    bool duplicate = false;
    std::optional<result_t<zlink::message_t>> downstream;
};

using filter_list_t = std::vector<handler_registry_t::filter_invoker_t>;
using filter_terminal_t = std::function<task_t<zlink::message_t> ()>;

task_t<zlink::message_t> invoke_filter_level (std::shared_ptr<const filter_list_t> filters,
                                              std::size_t index,
                                              service_provider_t *services,
                                              serializer_registry_t *serializers,
                                              handler_filter_context_t context,
                                              std::shared_ptr<filter_terminal_t> terminal);

/* Coroutine invariant (session-reconnect-and-coroutine-lifetime doc): the
 * shared_ptr parameters are taken by value. A filter may invoke next()
 * without awaiting it and return; the caller's closure that owned these
 * pointers is then destroyed while this coroutine is still suspended, so a
 * by-reference parameter would dangle at the post-await reads below. */
task_t<void> continue_filter_chain (std::shared_ptr<filter_next_state_t> state,
                                    std::shared_ptr<const filter_list_t> filters,
                                    std::size_t next_index,
                                    service_provider_t *services,
                                    serializer_registry_t *serializers,
                                    handler_filter_context_t context,
                                    std::shared_ptr<filter_terminal_t> terminal)
{
    state->lane
      .run ([&] {
          if (state->called) {
              state->duplicate = true;
              throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                           "handler filter next may be invoked at most once");
          }
          state->called = true;
      })
      .get ();

    try {
        auto message = co_await invoke_filter_level (filters, next_index, services, serializers,
                                                     std::move (context), terminal);
        state->lane
          .run (
            [&] { state->downstream = result_t<zlink::message_t>::success (std::move (message)); })
          .get ();
    }
    catch (const framework_exception_t &) {
        const auto failure = detail::current_exception_result<zlink::message_t> ();
        state->lane.run ([&] { state->downstream = failure; }).get ();
        throw;
    }
    co_return;
}

task_t<zlink::message_t> invoke_filter_level (std::shared_ptr<const filter_list_t> filters,
                                              std::size_t index,
                                              service_provider_t *services,
                                              serializer_registry_t *serializers,
                                              handler_filter_context_t context,
                                              std::shared_ptr<filter_terminal_t> terminal)
{
    if (index >= filters->size ()) {
        co_return co_await (*terminal) ();
    }

    auto next_state = std::make_shared<filter_next_state_t> ();
    co_await (*filters)[index](*services, *serializers, context,
                               [next_state, filters, next_index = index + 1, services, serializers,
                                context, terminal] () mutable {
                                   return continue_filter_chain (next_state, filters, next_index,
                                                                 services, serializers,
                                                                 std::move (context), terminal);
                               });

    const auto downstream = next_state->lane.run_sync ([&] {
        if (next_state->duplicate) {
            throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                         "handler filter next may be invoked at most once");
        }
        if (!next_state->called) {
            if (is_request_dispatch (context.dispatch_kind)) {
                throw framework_exception_t (
                  framework_error_kind_t::rejected,
                  "handler filter rejected the request without invoking next");
            }
            return result_t<zlink::message_t>::success (zlink::message_t{});
        }
        if (!next_state->downstream) {
            throw framework_exception_t (
              framework_error_kind_t::internal_failure,
              "handler filter returned before its continuation completed");
        }
        return *next_state->downstream;
    });
    co_return downstream.value ();
}

} // namespace

namespace detail
{

struct handler_entry_t
{
    handler_descriptor_t descriptor;
    handler_registry_t::internal_invoker_t invoker;
    std::function<void (serializer_registry_t &)> bind_codecs;
};

struct handler_key_t
{
    std::string channel_name;
    std::string topic;
    std::string packet_name;

    friend bool operator< (const handler_key_t &left, const handler_key_t &right) noexcept
    {
        if (left.channel_name != right.channel_name) {
            return left.channel_name < right.channel_name;
        }
        if (left.topic != right.topic) {
            return left.topic < right.topic;
        }
        return left.packet_name < right.packet_name;
    }
};

handler_key_t make_handler_key (std::string_view channel_name,
                                std::string_view topic,
                                std::string_view packet_name,
                                handler_kind_t kind = handler_kind_t::send)
{
    return {std::string (channel_name),
            kind == handler_kind_t::event ? std::string{} : std::string (topic),
            std::string (packet_name)};
}

const handler_entry_t *
find_by_channel_packet (const std::map<handler_key_t, handler_entry_t> &handlers,
                        std::string_view channel_name,
                        std::string_view packet_name)
{
    for (const auto &[_, entry] : handlers) {
        if (entry.descriptor.channel_name == channel_name
            && entry.descriptor.packet_name == packet_name) {
            return &entry;
        }
    }
    return nullptr;
}

const handler_entry_t *find_handler_entry (const std::map<handler_key_t, handler_entry_t> &handlers,
                                           std::string_view channel_name,
                                           std::string_view topic,
                                           std::string_view packet_name,
                                           bool allow_packet_fallback)
{
    const auto found = handlers.find (make_handler_key (channel_name, topic, packet_name));
    if (found != handlers.end ()) {
        return &found->second;
    }
    if (!topic.empty ()) {
        const auto event = handlers.find (
          make_handler_key (channel_name, topic, packet_name, handler_kind_t::event));
        if (event != handlers.end () && event->second.descriptor.kind == handler_kind_t::event) {
            return &event->second;
        }
    }
    return allow_packet_fallback && topic.empty ()
             ? find_by_channel_packet (handlers, channel_name, packet_name)
             : nullptr;
}

/// Fills the routing-derived fields the caller left open so every handler sees the same context
/// regardless of which dispatch surface produced it.
inbound_message_context_t resolve_inbound_context (const inbound_message_context_t &inbound,
                                                   const handler_descriptor_t &descriptor,
                                                   std::string_view channel_name,
                                                   std::string_view packet_name)
{
    inbound_message_context_t resolved = inbound;
    if (!resolved.message.channel_name && !channel_name.empty ()) {
        resolved.message.channel_name = std::string (channel_name);
    }
    if (resolved.message.packet_name.empty ()) {
        resolved.message.packet_name =
          packet_name.empty () ? descriptor.packet_name : std::string (packet_name);
    }
    if (resolved.topic.empty ()) {
        resolved.topic = descriptor.topic;
    }
    return resolved;
}

class handler_registry_state_t
{
  public:
    std::stop_source wait_stop;
    std::map<handler_key_t, handler_entry_t> handlers;
    std::shared_ptr<const filter_list_t> filters = std::make_shared<const filter_list_t> ();
    handler_registry_t::failure_observer_t failure_observer;
};

void cancel_handler_waits (handler_registry_t &registry) noexcept
{
    registry._state->wait_stop.request_stop ();
}

void configure_handler_invocation_executor ()
{
    (void) handler_invocation_executor ();
}

std::shared_ptr<runtime::offload_executor_t> handler_invocation_executor ()
{
    std::lock_guard lock (handler_invocation_executor_mutex ());
    if (!handler_invocation_executor_ref ()) {
        struct execution_resources_t
        {
            // Destroy application work before releasing its infrastructure resource.
            std::shared_ptr<runtime::offload_executor_t> infrastructure =
              runtime::infrastructure_executor ();
            runtime::offload_executor_t application{
              0,
              std::max<std::size_t> (1, ::zlink::framework::runtime::available_processor_count ()),
              std::chrono::milliseconds (100), "zlink-handler"};
        };
        auto resources = std::make_shared<execution_resources_t> ();
        handler_invocation_executor_ref () =
          std::shared_ptr<runtime::offload_executor_t> (resources, &resources->application);
    }
    return handler_invocation_executor_ref ();
}

void shutdown_handler_invocation_executor () noexcept
{
    std::shared_ptr<runtime::offload_executor_t> executor;
    {
        std::lock_guard lock (handler_invocation_executor_mutex ());
        executor = std::move (handler_invocation_executor_ref ());
    }
    if (executor) {
        executor->drain ();
    }
}

} // namespace detail

handler_registry_t::handler_registry_t () :
    _state (std::make_unique<detail::handler_registry_state_t> ())
{
}

handler_registry_t::~handler_registry_t () = default;

handler_registry_t::handler_registry_t (handler_registry_t &&) noexcept = default;

handler_registry_t &handler_registry_t::operator= (handler_registry_t &&) noexcept = default;

handler_registry_t &handler_registry_t::observe_failures (failure_observer_t observer)
{
    _state->failure_observer = std::move (observer);
    return *this;
}

handler_registry_t &handler_registry_t::add_filter (filter_invoker_t filter)
{
    auto filters = std::make_shared<filter_list_t> (*_state->filters);
    filters->push_back (std::move (filter));
    _state->filters = std::move (filters);
    return *this;
}

task_t<zlink::message_t>
handler_registry_t::invoke_filters_async (handler_dispatch_kind_t dispatch_kind,
                                          service_provider_t &services,
                                          serializer_registry_t &serializers,
                                          const message_context_t &context,
                                          terminal_invoker_t terminal) const
{
    const detail::ambient_context_scope_t invocation (nullptr, this,
                                                      _state->wait_stop.get_token ());
    const auto filters = _state->filters;
    if (filters->empty ()) {
        try {
            return terminal ();
        }
        catch (...) {
            return task_t<zlink::message_t> (detail::current_exception_result<zlink::message_t> ());
        }
    }
    auto filter_context = handler_filter_context_t{context, dispatch_kind};
    auto owned_terminal = std::make_shared<filter_terminal_t> (std::move (terminal));
    return invoke_filter_level (filters, 0, &services, &serializers, std::move (filter_context),
                                owned_terminal);
}

const handler_descriptor_t *handler_registry_t::find (std::string_view channel_name,
                                                      std::string_view packet_name) const
{
    return find (channel_name, "", packet_name);
}

const handler_descriptor_t *handler_registry_t::find (std::string_view channel_name,
                                                      std::string_view topic,
                                                      std::string_view packet_name) const
{
    const auto *entry =
      detail::find_handler_entry (_state->handlers, channel_name, topic, packet_name, false);
    return entry == nullptr ? nullptr : &entry->descriptor;
}

result_t<zlink::message_t>
handler_registry_t::invoke (std::string_view channel_name,
                            std::string_view packet_name,
                            service_provider_t &services,
                            serializer_registry_t &serializers,
                            const zlink::message_t &message,
                            const detail::inbound_message_context_t &inbound) const
{
    return invoke (channel_name, "", packet_name, services, serializers, message, inbound);
}

result_t<zlink::message_t>
handler_registry_t::invoke (std::string_view channel_name,
                            std::string_view topic,
                            std::string_view packet_name,
                            service_provider_t &services,
                            serializer_registry_t &serializers,
                            const zlink::message_t &message,
                            const detail::inbound_message_context_t &inbound) const
{
    const auto *entry =
      detail::find_handler_entry (_state->handlers, channel_name, topic, packet_name, true);
    if (entry == nullptr) {
        return result_t<zlink::message_t>::failure (framework_error_kind_t::not_found,
                                                    "handler is not registered");
    }

    auto invoke_body = [this, entry, &services, &serializers,
                        owned_message = std::make_shared<zlink::message_t> (message),
                        owned_inbound = detail::resolve_inbound_context (
                          inbound, entry->descriptor, channel_name, packet_name)] () mutable {
        const detail::ambient_context_scope_t owner_context (nullptr, this,
                                                             _state->wait_stop.get_token ());
        result_t<zlink::message_t> result = result_t<zlink::message_t>::failure (
          framework_error_kind_t::internal_failure, "handler failed");
        try {
            result = invoke_filters_async (
                       dispatch_kind_for (entry->descriptor.kind), services, serializers,
                       owned_inbound.message,
                       [&services, &serializers, entry, owned_message, &owned_inbound] {
                           if (owned_inbound.before_application_handler) {
                               auto before =
                                 std::exchange (owned_inbound.before_application_handler, {});
                               before ();
                           }
                           return entry->invoker (services, serializers, *owned_message,
                                                  owned_inbound, nullptr);
                       })
                       .result ();
            if (!result)
                result.value ();
        }
        catch (const framework_exception_t &) {
            result = detail::current_exception_result<zlink::message_t> ();
        }
        catch (const std::exception &error) {
            result = result_t<zlink::message_t>::failure (framework_error_kind_t::internal_failure,
                                                          error.what ());
        }
        catch (...) {
            result = result_t<zlink::message_t>::failure (framework_error_kind_t::internal_failure,
                                                          "handler threw an exception");
        }
        if (!result && result.error () != nullptr) {
            emit_failure (entry->descriptor, *result.error ());
        }
        return result;
    };

    auto completion = std::make_shared<task_completion_source_t<zlink::message_t>> ();
    auto task = completion->task ();
    try {
        auto executor = detail::handler_invocation_executor ();
        if (!executor) {
            return detail::boundary_failure<zlink::message_t> (
              detail::boundary_error_t::shutdown, "handler invocation executor is not running");
        }
        executor->submit ([completion, invoke_body = std::move (invoke_body)] () mutable {
            completion->complete (invoke_body ());
        });
    }
    catch (const std::exception &error) {
        completion->complete (result_t<zlink::message_t>::failure (
          framework_error_kind_t::internal_failure, error.what ()));
    }
    catch (...) {
        completion->complete (result_t<zlink::message_t>::failure (
          framework_error_kind_t::internal_failure, "handler executor rejected invocation"));
    }
    return detail::task_result_access_t::read (task);
}

task_t<zlink::message_t>
handler_registry_t::invoke_async (std::string_view channel_name,
                                  std::string_view topic,
                                  std::string_view packet_name,
                                  service_provider_t &services,
                                  serializer_registry_t &serializers,
                                  const zlink::message_t &message,
                                  const detail::inbound_message_context_t &inbound) const
{
    try {
        return runtime::handler_coroutine_executor ().submit<zlink::message_t> (
          [this, channel_name = std::string (channel_name), topic = std::string (topic),
           packet_name = std::string (packet_name), &services, &serializers, message,
           inbound] () mutable -> boost::asio::awaitable<result_t<zlink::message_t>> {
              co_return co_await runtime::await_task_result (invoke_on_handler_executor (
                std::move (channel_name), std::move (topic), std::move (packet_name), services,
                serializers, std::move (message), std::move (inbound)));
          });
    }
    catch (const std::exception &error) {
        return task_t<zlink::message_t> (result_t<zlink::message_t>::failure (
          framework_error_kind_t::internal_failure, error.what ()));
    }
    catch (...) {
        return task_t<zlink::message_t> (result_t<zlink::message_t>::failure (
          framework_error_kind_t::internal_failure, "handler executor rejected invocation"));
    }
}

task_t<zlink::message_t> handler_registry_t::invoke_on_handler_executor (
  std::string channel_name,
  std::string topic,
  std::string packet_name,
  service_provider_t &services,
  serializer_registry_t &serializers,
  zlink::message_t message,
  detail::inbound_message_context_t inbound,
  std::shared_ptr<encoded_payload_t> serialized_reply) const
{
    const auto *entry =
      detail::find_handler_entry (_state->handlers, channel_name, topic, packet_name, true);
    if (entry == nullptr)
        co_return result_t<zlink::message_t>::failure (framework_error_kind_t::not_found,
                                                       "handler is not registered");
    auto owned_inbound = detail::resolve_inbound_context (
      std::exchange (inbound, {}), entry->descriptor, channel_name, packet_name);
    result_t<zlink::message_t> result = result_t<zlink::message_t>::failure (
      framework_error_kind_t::internal_failure, "handler failed");
    try {
        result = result_t<zlink::message_t>::success (co_await invoke_filters_async (
          dispatch_kind_for (entry->descriptor.kind), services, serializers, owned_inbound.message,
          [&services, &serializers, entry, &message, &owned_inbound, &serialized_reply] {
              if (owned_inbound.before_application_handler) {
                  auto before = std::exchange (owned_inbound.before_application_handler, {});
                  before ();
              }
              return entry->invoker (services, serializers, message, owned_inbound,
                                     serialized_reply.get ());
          }));
    }
    catch (const framework_exception_t &) {
        result = detail::current_exception_result<zlink::message_t> ();
    }
    catch (...) {
        result = result_t<zlink::message_t>::failure (framework_error_kind_t::internal_failure,
                                                      "handler threw an exception");
    }
    if (!result && result.error () != nullptr)
        emit_failure (entry->descriptor, *result.error ());
    co_return result;
}

zlink::message_t handler_registry_t::retain_handler_reply (encoded_payload_t payload,
                                                           encoded_payload_t *serialized_reply)
{
    if (!serialized_reply)
        return detail::encoded_payload_to_raw (std::move (payload));
    *serialized_reply = std::move (payload);
    return detail::encoded_payload_to_raw (*serialized_reply);
}

void handler_registry_t::bind_codecs (serializer_registry_t &serializers)
{
    for (auto &[_, entry] : _state->handlers)
        if (entry.bind_codecs)
            entry.bind_codecs (serializers);
}

handler_registry_t &
handler_registry_t::add_handler (handler_descriptor_t descriptor,
                                 internal_invoker_t invoker,
                                 std::function<void (serializer_registry_t &)> bind_codecs)
{
    const auto duplicate_packet =
      std::any_of (_state->handlers.begin (), _state->handlers.end (), [&] (const auto &entry) {
          const auto &existing = entry.second.descriptor;
          if (existing.channel_name != descriptor.channel_name || existing.kind != descriptor.kind
              || existing.packet_name != descriptor.packet_name) {
              return false;
          }
          return existing.topic == descriptor.topic || existing.topic.empty ()
                 || descriptor.topic.empty ();
      });
    if (duplicate_packet) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "duplicate handler registration");
    }
    const auto key = detail::make_handler_key (descriptor.channel_name, descriptor.topic,
                                               descriptor.packet_name, descriptor.kind);
    const auto [_, inserted] = _state->handlers.emplace (
      key, detail::handler_entry_t{std::move (descriptor), std::move (invoker),
                                   std::move (bind_codecs)});
    if (!inserted) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "duplicate handler registration");
    }
    return *this;
}

void handler_registry_t::emit_failure (const handler_descriptor_t &descriptor,
                                       const framework_exception_t &error) const
{
    if (!_state->failure_observer) {
        return;
    }
    _state->failure_observer (handler_failure_event_t{descriptor, error.kind (), error.what ()});
}

} // namespace zlink::framework
