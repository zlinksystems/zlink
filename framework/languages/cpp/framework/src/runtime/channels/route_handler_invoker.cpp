/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/channels/route_handler_invoker.hpp"
#include "runtime/messaging/application_failure.hpp"
#include "runtime/configuration/service_scope.hpp"
#include <functional>
#include <utility>

namespace zlink::framework::detail
{
task_t<std::optional<route_dispatch_reply_t>>
route_handler_invoker_t::invoke (const route_handler_registry_t::entry_t &handler,
                                 const handler_registry_t &filters,
                                 handler_dispatch_kind_t dispatch_kind,
                                 service_provider_t &services,
                                 serializer_registry_t &serializers,
                                 zlink::message_t incoming_message,
                                 framework::route_message_context_t incoming_context,
                                 std::function<void ()> incoming_before,
                                 completion_t incoming_complete,
                                 runtime::application_dispatch_terminal_owner_t incoming_terminal,
                                 runtime::offload_executor_t *executor)
{
    auto terminal = std::move (incoming_terminal);
    auto message = std::move (incoming_message);
    auto context = std::move (incoming_context);
    auto before_application_handler = std::move (incoming_before);
    const auto enter_handler = [&] {
        terminal.enter_handler ();
        if (before_application_handler)
            before_application_handler ();
    };
    auto complete = std::move (incoming_complete);
    incoming_message = zlink::message_t{};
    incoming_before = {};
    incoming_complete = {};
    std::optional<service_scope_t> invocation_scope;
    auto result = result_t<zlink::message_t>::success (zlink::message_t{});
    try {
        invocation_scope.emplace (
          service_scope_t::create (services, service_scope_kind_t::handler_invocation));
        auto &invocation_services = invocation_scope->provider ();
        auto pending = filters.invoke_filters_async (
          dispatch_kind, invocation_services, serializers, context,
          [&handler, &invocation_services, &serializers, &message, &context, &enter_handler] {
              return handler.invoker (invocation_services, serializers, message, context,
                                      handler_start_callback_ref_t (enter_handler));
          });
        if (!pending.await_ready () && executor)
            terminal.retain_physical_work (
              executor->retain_internal_work (&handler.descriptor.packet_name));
        auto reply = co_await pending;
        result = result_t<zlink::message_t>::success (std::move (reply));
    }
    catch (const framework_exception_t &) {
        result = result_access_t::failure<zlink::message_t> (
          runtime::messaging::handler_failure (std::current_exception ()));
    }
    catch (...) {
        result = dispatch_kind == handler_dispatch_kind_t::node_direct_request
                     || dispatch_kind == handler_dispatch_kind_t::channel_request
                   ? result_access_t::failure<zlink::message_t> (
                       runtime::messaging::application_failure_from_current_exception ())
                   : current_exception_result<zlink::message_t> ();
    }
    // Reply encoding/submission and scope cleanup belong to this completing turn.
    // Frame-local terminal ownership follows scope, payload and callback cleanup.
    auto completed = result_t<std::optional<route_dispatch_reply_t>>::success (std::nullopt);
    try {
        completed = std::visit (
          [&] (const auto &completion) {
              using completion_type = std::decay_t<decltype (completion)>;
              if constexpr (std::is_same_v<completion_type, route_request_completion_t>)
                  return completion (result, context);
              else {
                  if constexpr (std::is_same_v<completion_type, callback_completion_t>) {
                      if (completion)
                          return completion (result);
                  }
                  return result
                           ? result_t<std::optional<route_dispatch_reply_t>>::success (std::nullopt)
                           : propagate_failure<std::optional<route_dispatch_reply_t>> (
                               result, "routed handler failed");
              }
          },
          complete);
    }
    catch (...) {
        completed = current_exception_result<std::optional<route_dispatch_reply_t>> ();
    }
    if (invocation_scope)
        invocation_scope->close ();
    invocation_scope.reset ();
    before_application_handler = {};
    message = zlink::message_t{};
    result = result_t<zlink::message_t>::success (zlink::message_t{});
    complete = {};
    co_return completed;
}
} // namespace zlink::framework::detail
