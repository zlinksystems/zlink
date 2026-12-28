/* SPDX-License-Identifier: Elastic-2.0 */

#include "../utils/available_processor_count.hpp"

#include <zlink/framework/contracts/handlers/handler_registry.hpp>

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/dispatch/process_lifetime_storage.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"

#include <algorithm>
#include <atomic>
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

struct handler_executor_storage_tag_t;

std::mutex &handler_invocation_executor_mutex ()
{
    return runtime::process_lifetime_storage<std::mutex, handler_executor_storage_tag_t> ();
}

std::shared_ptr<runtime::offload_executor_t> &handler_invocation_executor_ref ()
{
    return runtime::process_lifetime_storage<std::shared_ptr<runtime::offload_executor_t>,
                                             handler_executor_storage_tag_t> ();
}

std::size_t &handler_invocation_executor_host_owners ()
{
    return runtime::process_lifetime_storage<std::size_t, handler_executor_storage_tag_t> ();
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
    handler_registry_t::invoker_t invoker;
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

// Borrowed form of handler_key_t so a lookup compares in place instead of copying three strings.
struct handler_key_view_t
{
    std::string_view channel_name;
    std::string_view topic;
    std::string_view packet_name;
};

struct handler_key_less_t
{
    using is_transparent = void;

    static handler_key_view_t view (const handler_key_t &key) noexcept
    {
        return {key.channel_name, key.topic, key.packet_name};
    }
    static handler_key_view_t view (const handler_key_view_t &key) noexcept { return key; }

    template <typename TLeft, typename TRight>
    bool operator() (const TLeft &left_key, const TRight &right_key) const noexcept
    {
        const auto left = view (left_key);
        const auto right = view (right_key);
        if (left.channel_name != right.channel_name)
            return left.channel_name < right.channel_name;
        if (left.topic != right.topic)
            return left.topic < right.topic;
        return left.packet_name < right.packet_name;
    }
};

using handler_map_t = std::map<handler_key_t, handler_entry_t, handler_key_less_t>;

handler_key_t make_handler_key (std::string_view channel_name,
                                std::string_view topic,
                                std::string_view packet_name,
                                handler_kind_t kind = handler_kind_t::send)
{
    return {std::string (channel_name),
            kind == handler_kind_t::event ? std::string{} : std::string (topic),
            std::string (packet_name)};
}

const handler_entry_t *find_by_channel_packet (const handler_map_t &handlers,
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

const handler_entry_t *find_handler_entry (const handler_map_t &handlers,
                                           std::string_view channel_name,
                                           std::string_view topic,
                                           std::string_view packet_name,
                                           bool allow_packet_fallback)
{
    const auto found = handlers.find (handler_key_view_t{channel_name, topic, packet_name});
    if (found != handlers.end ()) {
        return &found->second;
    }
    if (!topic.empty ()) {
        // An event is registered without a topic key.
        const auto event = handlers.find (handler_key_view_t{channel_name, {}, packet_name});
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
void resolve_inbound_context_in_place (inbound_message_context_t &resolved,
                                       const handler_descriptor_t &descriptor,
                                       std::string_view channel_name,
                                       std::string_view packet_name)
{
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
}

inbound_message_context_t resolve_inbound_context (const inbound_message_context_t &inbound,
                                                   const handler_descriptor_t &descriptor,
                                                   std::string_view channel_name,
                                                   std::string_view packet_name)
{
    inbound_message_context_t resolved = inbound;
    resolve_inbound_context_in_place (resolved, descriptor, channel_name, packet_name);
    return resolved;
}

class handler_registry_state_t
{
  public:
    std::stop_source wait_stop;
    handler_map_t handlers;
    std::shared_ptr<const filter_list_t> filters = std::make_shared<const filter_list_t> ();
    handler_registry_t::failure_observer_t failure_observer;
};

void cancel_handler_waits (handler_registry_t &registry) noexcept
{
    registry._state->wait_stop.request_stop ();
}

std::shared_ptr<runtime::offload_executor_t> handler_invocation_executor_locked ();

void acquire_handler_invocation_executor_host ()
{
    std::lock_guard lock (handler_invocation_executor_mutex ());
    (void) handler_invocation_executor_locked ();
    ++handler_invocation_executor_host_owners ();
}

std::shared_ptr<runtime::offload_executor_t> handler_invocation_executor_locked ()
{
    if (!handler_invocation_executor_ref ()) {
        struct execution_resources_t
        {
            // Destroy application work before releasing its infrastructure resource.
            std::shared_ptr<runtime::offload_executor_t> infrastructure =
              runtime::infrastructure_executor ();
            runtime::offload_executor_t application{
              0,
              ::zlink::framework::runtime::default_channel_handler_worker_count (),
              ::zlink::framework::runtime::default_worker_idle_timeout,
              "zlink-handler",
              ::zlink::framework::runtime::default_channel_handler_worker_count (),
              ::zlink::framework::runtime::default_application_worker_budget ()};
        };
        auto resources = std::make_shared<execution_resources_t> ();
        handler_invocation_executor_ref () =
          std::shared_ptr<runtime::offload_executor_t> (resources, &resources->application);
    }
    return handler_invocation_executor_ref ();
}

std::shared_ptr<runtime::offload_executor_t> handler_invocation_executor ()
{
    std::lock_guard lock (handler_invocation_executor_mutex ());
    return handler_invocation_executor_locked ();
}

void shutdown_handler_invocation_executor () noexcept
{
    std::shared_ptr<runtime::offload_executor_t> executor;
    {
        std::lock_guard lock (handler_invocation_executor_mutex ());
        auto &owners = handler_invocation_executor_host_owners ();
        if (owners == 0 || --owners != 0)
            return;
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
            result =
              invoke_filters_async (
                dispatch_kind_for (entry->descriptor.kind), services, serializers,
                owned_inbound.message,
                [&services, &serializers, entry, owned_message, &owned_inbound] {
                    if (owned_inbound.before_application_handler) {
                        auto before = std::exchange (owned_inbound.before_application_handler, {});
                        before ();
                    }
                    return entry->invoker (services, serializers, *owned_message, owned_inbound);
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
        runtime::offload_executor_t::retired_worker_joiner_t retired;
        {
            std::lock_guard lock (detail::handler_invocation_executor_mutex ());
            auto executor = detail::handler_invocation_executor_locked ();
            if (!executor) {
                return detail::boundary_failure<zlink::message_t> (
                  detail::boundary_error_t::shutdown,
                  "handler invocation executor is not running");
            }
            executor->submit ([completion, invoke_body = std::move (invoke_body)] () mutable {
                completion->complete (invoke_body ());
            }, retired);
        }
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

namespace
{
result_t<zlink::message_t> normalize_handler_outcome (result_t<zlink::message_t> outcome)
{
    if (outcome)
        return outcome;
    try {
        std::rethrow_exception (outcome.exception ());
    }
    catch (const framework_exception_t &) {
        return detail::current_exception_result<zlink::message_t> ();
    }
    catch (...) {
        return result_t<zlink::message_t>::failure (framework_error_kind_t::internal_failure,
                                                    "handler threw an exception");
    }
}

// Everything a filtered dispatch still needs while a filter is suspended. A filter may return while
// a next() it did not await is still running on another thread, so the handler entry and an outcome
// without entry take the callback through one exchange; only the first of them receives it. Such a
// filter already ends in an error, and that error may be published while the entry that won the
// exchange is still calling back. A filter that awaits next() never overlaps the two.
struct filtered_invocation_t
{
    filtered_invocation_t (const service_provider_t &invocation_services,
                           zlink::message_t &&incoming_message,
                           detail::inbound_message_context_t &&incoming_inbound) :
        services (invocation_services),
        message (std::move (incoming_message)),
        inbound (std::move (incoming_inbound))
    {
    }

    std::function<void ()> take_entry () noexcept
    {
        auto *owned = _entry.exchange (nullptr, std::memory_order_acq_rel);
        return owned ? std::exchange (*owned, {}) : std::function<void ()>{};
    }

    service_provider_t services;
    zlink::message_t message;
    detail::inbound_message_context_t inbound;

  private:
    std::atomic<std::function<void ()> *> _entry{&inbound.before_application_handler};
};

task_t<zlink::message_t> await_handler_outcome (
  const handler_descriptor_t *descriptor,
  task_t<zlink::message_t> pending,
  std::function<void (const handler_descriptor_t &, const framework_exception_t &)> emit,
  std::shared_ptr<filtered_invocation_t> filtered = {})
{
    std::optional<result_t<zlink::message_t>> outcome;
    try {
        outcome.emplace (result_t<zlink::message_t>::success (co_await pending));
    }
    catch (const framework_exception_t &) {
        outcome.emplace (detail::current_exception_result<zlink::message_t> ());
    }
    catch (...) {
        outcome.emplace (result_t<zlink::message_t>::failure (
          framework_error_kind_t::internal_failure, "handler threw an exception"));
    }
    // The frame outlives the published result, so an entry that never happened is settled here.
    if (filtered)
        filtered->take_entry ();
    if (!*outcome && outcome->error () != nullptr)
        emit (*descriptor, *outcome->error ());
    co_return std::move (*outcome);
}
} // namespace

task_t<zlink::message_t>
handler_registry_t::invoke_on_handler_executor (std::string channel_name,
                                                std::string topic,
                                                std::string packet_name,
                                                service_provider_t &services,
                                                serializer_registry_t &serializers,
                                                zlink::message_t message,
                                                detail::inbound_message_context_t inbound) const
{
    const auto *entry =
      detail::find_handler_entry (_state->handlers, channel_name, topic, packet_name, true);
    if (entry == nullptr)
        return task_t<zlink::message_t> (result_t<zlink::message_t>::failure (
          framework_error_kind_t::not_found, "handler is not registered"));
    detail::resolve_inbound_context_in_place (inbound, entry->descriptor, channel_name,
                                              packet_name);
    if (!_state->filters->empty ()) {
        auto filtered = std::make_shared<filtered_invocation_t> (services, std::move (message),
                                                                 std::move (inbound));
        auto pending = invoke_filters_async (
          dispatch_kind_for (entry->descriptor.kind), filtered->services, serializers,
          filtered->inbound.message, [filtered, &serializers, entry] {
              if (auto before = filtered->take_entry ())
                  before ();
              return entry->invoker (filtered->services, serializers, filtered->message,
                                     filtered->inbound);
          });
        if (!pending.await_ready ()) {
            return await_handler_outcome (
              &entry->descriptor, std::move (pending),
              [this] (const handler_descriptor_t &desc, const framework_exception_t &err) {
                  emit_failure (desc, err);
              },
              std::move (filtered));
        }
        auto outcome = normalize_handler_outcome (std::move (pending).result ());
        filtered->take_entry ();
        if (!outcome && outcome.error () != nullptr)
            emit_failure (entry->descriptor, *outcome.error ());
        return task_t<zlink::message_t> (std::move (outcome));
    }
    const detail::ambient_context_scope_t invocation (nullptr, this,
                                                      _state->wait_stop.get_token ());
    std::optional<result_t<zlink::message_t>> outcome;
    try {
        if (inbound.before_application_handler) {
            auto before = std::exchange (inbound.before_application_handler, {});
            before ();
        }
        auto pending = entry->invoker (services, serializers, message, inbound);
        if (!pending.await_ready ()) {
            return await_handler_outcome (
              &entry->descriptor, std::move (pending),
              [this] (const handler_descriptor_t &desc, const framework_exception_t &err) {
                  emit_failure (desc, err);
              });
        }
        outcome.emplace (normalize_handler_outcome (std::move (pending).result ()));
    }
    catch (const framework_exception_t &) {
        outcome.emplace (detail::current_exception_result<zlink::message_t> ());
    }
    catch (...) {
        outcome.emplace (result_t<zlink::message_t>::failure (
          framework_error_kind_t::internal_failure, "handler threw an exception"));
    }
    if (!*outcome && outcome->error () != nullptr)
        emit_failure (entry->descriptor, *outcome->error ());
    return task_t<zlink::message_t> (std::move (*outcome));
}

void handler_registry_t::bind_codecs (serializer_registry_t &serializers)
{
    for (auto &[_, entry] : _state->handlers)
        if (entry.bind_codecs)
            entry.bind_codecs (serializers);
}

handler_registry_t &
handler_registry_t::add_handler (handler_descriptor_t descriptor,
                                 invoker_t invoker,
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
