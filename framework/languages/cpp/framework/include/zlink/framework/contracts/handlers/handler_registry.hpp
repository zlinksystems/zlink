/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/codecs/serializer.hpp>
#include <zlink/framework/contracts/configuration/services.hpp>
#include <zlink/framework/contracts/detail/handler_invocation.hpp>
#include <zlink/framework/contracts/detail/message_name.hpp>
#include <zlink/framework/contracts/dispatch/execution.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>
#include <zlink/framework/contracts/errors/result.hpp>
#include <zlink/framework/contracts/messaging/message_context.hpp>

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <typeindex>
#include <type_traits>
#include <utility>

namespace zlink::framework
{

class handler_registry_t;
namespace detail
{
void cancel_handler_waits (handler_registry_t &) noexcept;
class handler_registry_state_t;
class route_handler_invoker_t;
class channel_runtime_t;
struct handler_entry_t;
} // namespace detail

enum class handler_kind_t
{
    request = 0,
    send = 1,
    event = 2
};

struct handler_options_t
{
    std::optional<std::string> packet_name;
    handler_execution_t execution = handler_execution_t::inline_on_runtime;
};

struct handler_descriptor_t
{
    std::string channel_name;
    std::string topic;
    std::string packet_name;
    handler_kind_t kind;
    handler_execution_t execution;
    std::type_index owner_type;
    std::type_index payload_type;
};

struct handler_failure_event_t
{
    handler_descriptor_t descriptor;
    framework_error_kind_t error_kind;
    std::string message;
};

/// Continues the current dispatch pipeline. A filter may call it at most once.
using handler_next_t = std::function<task_t<void> ()>;

class handler_registry_t
{
  public:
    using invoker_t =
      std::function<task_t<zlink::message_t> (service_provider_t &,
                                              serializer_registry_t &,
                                              const zlink::message_t &,
                                              const detail::inbound_message_context_t &)>;
    using failure_observer_t = std::function<void (const handler_failure_event_t &)>;
    using filter_invoker_t = std::function<task_t<void> (service_provider_t &,
                                                         serializer_registry_t &,
                                                         const handler_filter_context_t &,
                                                         handler_next_t)>;

    handler_registry_t ();
    ~handler_registry_t ();

    handler_registry_t (handler_registry_t &&) noexcept;
    handler_registry_t &operator= (handler_registry_t &&) noexcept;
    handler_registry_t (const handler_registry_t &) = delete;
    handler_registry_t &operator= (const handler_registry_t &) = delete;

    template <typename TOwner, typename TRequest, typename TReply>
    handler_registry_t &on_request (std::string channel_name,
                                    std::string topic,
                                    TReply (TOwner::*method) (const TRequest &),
                                    handler_options_t options = {})
    {
        const auto packet = options.packet_name.value_or (detail::message_name<TRequest> ());
        auto codecs = std::make_shared<detail::handler_codec_plan_t<TRequest, TReply>> ();
        return add_handler (
          {std::move (channel_name), std::move (topic), packet, handler_kind_t::request,
           options.execution, std::type_index (typeid (TOwner)),
           std::type_index (typeid (TRequest))},
          [method, codecs] (service_provider_t &services, serializer_registry_t &serializers,
                            const zlink::message_t &message,
                            const detail::inbound_message_context_t &inbound,
                            encoded_payload_t *serialized_reply) -> task_t<zlink::message_t> {
              try {
                  auto &owner = detail::create_dispatch_instance<TOwner> (services);
                  auto request = codecs->deserialize (serializers, message,
                                                      inbound.message.content_type.value_or (""));
                  auto reply = (owner.*method) (request);
                  return task_t<zlink::message_t> (
                    result_t<zlink::message_t>::success (retain_handler_reply (
                      codecs->serialize (serializers, reply), serialized_reply)));
              }
              catch (...) {
                  return task_t<zlink::message_t> (
                    detail::current_exception_result<zlink::message_t> ());
              }
          },
          [codecs] (serializer_registry_t &serializers) { codecs->bind (serializers); });
    }

    template <typename TOwner, typename TRequest, typename TReply>
    handler_registry_t &on_request (std::string channel_name,
                                    std::string topic,
                                    task_t<TReply> (TOwner::*method) (const TRequest &),
                                    handler_options_t options = {})
    {
        const auto packet = options.packet_name.value_or (detail::message_name<TRequest> ());
        auto codecs = std::make_shared<detail::handler_codec_plan_t<TRequest, TReply>> ();
        return add_handler (
          {std::move (channel_name), std::move (topic), packet, handler_kind_t::request,
           options.execution, std::type_index (typeid (TOwner)),
           std::type_index (typeid (TRequest))},
          [method, codecs] (service_provider_t &services, serializer_registry_t &serializers,
                            const zlink::message_t &message,
                            const detail::inbound_message_context_t &inbound,
                            encoded_payload_t *serialized_reply) -> task_t<zlink::message_t> {
              const auto plan = codecs;
              try {
                  auto &owner = detail::create_dispatch_instance<TOwner> (services);
                  auto request = plan->deserialize (serializers, message,
                                                    inbound.message.content_type.value_or (""));
                  auto reply = co_await (owner.*method) (request);
                  co_return result_t<zlink::message_t>::success (
                    retain_handler_reply (plan->serialize (serializers, reply), serialized_reply));
              }
              catch (...) {
                  co_return detail::current_exception_result<zlink::message_t> ();
              }
          },
          [codecs] (serializer_registry_t &serializers) { codecs->bind (serializers); });
    }

    template <typename TOwner, typename TRequest, typename TReply>
    handler_registry_t &on_request (std::string channel_name,
                                    std::string topic,
                                    TReply (TOwner::*method) (const TRequest &,
                                                              const message_context_t &),
                                    handler_options_t options = {})
    {
        const auto packet = options.packet_name.value_or (detail::message_name<TRequest> ());
        handler_descriptor_t descriptor{std::move (channel_name),
                                        std::move (topic),
                                        packet,
                                        handler_kind_t::request,
                                        options.execution,
                                        std::type_index (typeid (TOwner)),
                                        std::type_index (typeid (TRequest))};
        auto codecs = std::make_shared<detail::handler_codec_plan_t<TRequest, TReply>> ();
        return add_handler (
          std::move (descriptor),
          [method, codecs] (service_provider_t &services, serializer_registry_t &serializers,
                            const zlink::message_t &message,
                            const detail::inbound_message_context_t &inbound,
                            encoded_payload_t *serialized_reply) -> task_t<zlink::message_t> {
              try {
                  auto &owner = detail::create_dispatch_instance<TOwner> (services);
                  auto request = codecs->deserialize (serializers, message,
                                                      inbound.message.content_type.value_or (""));
                  auto reply = (owner.*method) (request, inbound.message);
                  return task_t<zlink::message_t> (
                    result_t<zlink::message_t>::success (retain_handler_reply (
                      codecs->serialize (serializers, reply), serialized_reply)));
              }
              catch (...) {
                  return task_t<zlink::message_t> (
                    detail::current_exception_result<zlink::message_t> ());
              }
          },
          [codecs] (serializer_registry_t &serializers) { codecs->bind (serializers); });
    }

    template <typename TOwner, typename TRequest, typename TReply>
    handler_registry_t &on_request (std::string channel_name,
                                    std::string topic,
                                    task_t<TReply> (TOwner::*method) (const TRequest &,
                                                                      const message_context_t &),
                                    handler_options_t options = {})
    {
        const auto packet = options.packet_name.value_or (detail::message_name<TRequest> ());
        handler_descriptor_t descriptor{std::move (channel_name),
                                        std::move (topic),
                                        packet,
                                        handler_kind_t::request,
                                        options.execution,
                                        std::type_index (typeid (TOwner)),
                                        std::type_index (typeid (TRequest))};
        auto codecs = std::make_shared<detail::handler_codec_plan_t<TRequest, TReply>> ();
        return add_handler (
          std::move (descriptor),
          [method, codecs] (service_provider_t &services, serializer_registry_t &serializers,
                            const zlink::message_t &message,
                            const detail::inbound_message_context_t &inbound,
                            encoded_payload_t *serialized_reply) -> task_t<zlink::message_t> {
              const auto plan = codecs;
              try {
                  auto &owner = detail::create_dispatch_instance<TOwner> (services);
                  auto request = plan->deserialize (serializers, message,
                                                    inbound.message.content_type.value_or (""));
                  auto reply = co_await (owner.*method) (request, inbound.message);
                  co_return result_t<zlink::message_t>::success (
                    retain_handler_reply (plan->serialize (serializers, reply), serialized_reply));
              }
              catch (...) {
                  co_return detail::current_exception_result<zlink::message_t> ();
              }
          },
          [codecs] (serializer_registry_t &serializers) { codecs->bind (serializers); });
    }

    template <typename TOwner, typename TRequest, typename TReply>
    handler_registry_t &request (std::string channel_name,
                                 std::string topic,
                                 TReply (TOwner::*method) (const TRequest &),
                                 handler_options_t options = {})
    {
        return on_request<TOwner, TRequest, TReply> (std::move (channel_name), std::move (topic),
                                                     method, std::move (options));
    }

    template <typename TOwner, typename TRequest, typename TReply>
    handler_registry_t &request (std::string channel_name,
                                 std::string topic,
                                 task_t<TReply> (TOwner::*method) (const TRequest &),
                                 handler_options_t options = {})
    {
        return on_request<TOwner, TRequest, TReply> (std::move (channel_name), std::move (topic),
                                                     method, std::move (options));
    }

    template <typename TOwner, typename TRequest, typename TReply>
    handler_registry_t &request (std::string channel_name,
                                 std::string topic,
                                 TReply (TOwner::*method) (const TRequest &,
                                                           const message_context_t &),
                                 handler_options_t options = {})
    {
        return on_request<TOwner, TRequest, TReply> (std::move (channel_name), std::move (topic),
                                                     method, std::move (options));
    }

    template <typename TOwner, typename TRequest, typename TReply>
    handler_registry_t &request (std::string channel_name,
                                 std::string topic,
                                 task_t<TReply> (TOwner::*method) (const TRequest &,
                                                                   const message_context_t &),
                                 handler_options_t options = {})
    {
        return on_request<TOwner, TRequest, TReply> (std::move (channel_name), std::move (topic),
                                                     method, std::move (options));
    }

    template <typename TOwner, typename TMessage>
    handler_registry_t &on_send (std::string channel_name,
                                 std::string topic,
                                 void (TOwner::*method) (const TMessage &),
                                 handler_options_t options = {})
    {
        return add_void_member_handler<TOwner, TMessage> (std::move (channel_name),
                                                          std::move (topic), handler_kind_t::send,
                                                          method, std::move (options));
    }

    template <typename TOwner, typename TMessage>
    handler_registry_t &on_send (std::string channel_name,
                                 std::string topic,
                                 task_t<void> (TOwner::*method) (const TMessage &),
                                 handler_options_t options = {})
    {
        return add_task_member_handler<TOwner, TMessage> (std::move (channel_name),
                                                          std::move (topic), handler_kind_t::send,
                                                          method, std::move (options));
    }

    template <typename TOwner, typename TMessage>
    handler_registry_t &on_send (std::string channel_name,
                                 std::string topic,
                                 void (TOwner::*method) (const TMessage &,
                                                         const message_context_t &),
                                 handler_options_t options = {})
    {
        return add_context_void_member_handler<TOwner, TMessage, message_context_t> (
          std::move (channel_name), std::move (topic), handler_kind_t::send, method,
          std::move (options));
    }

    template <typename TOwner, typename TMessage>
    handler_registry_t &on_send (std::string channel_name,
                                 std::string topic,
                                 task_t<void> (TOwner::*method) (const TMessage &,
                                                                 const message_context_t &),
                                 handler_options_t options = {})
    {
        return add_context_task_member_handler<TOwner, TMessage, message_context_t> (
          std::move (channel_name), std::move (topic), handler_kind_t::send, method,
          std::move (options));
    }

    template <typename TOwner, typename TEvent>
    handler_registry_t &on_event (std::string channel_name,
                                  void (TOwner::*method) (const TEvent &),
                                  handler_options_t options = {})
    {
        return add_void_member_handler<TOwner, TEvent> (
          std::move (channel_name), {}, handler_kind_t::event, method, std::move (options));
    }

    template <typename TOwner, typename TEvent>
    handler_registry_t &on_event (std::string channel_name,
                                  task_t<void> (TOwner::*method) (const TEvent &),
                                  handler_options_t options = {})
    {
        return add_task_member_handler<TOwner, TEvent> (
          std::move (channel_name), {}, handler_kind_t::event, method, std::move (options));
    }

    template <typename TOwner, typename TEvent>
    handler_registry_t &on_event (std::string channel_name,
                                  void (TOwner::*method) (const TEvent &,
                                                          const publish_message_context_t &),
                                  handler_options_t options = {})
    {
        return add_context_void_member_handler<TOwner, TEvent, publish_message_context_t> (
          std::move (channel_name), {}, handler_kind_t::event, method, std::move (options));
    }

    template <typename TOwner, typename TEvent>
    handler_registry_t &
    on_event (std::string channel_name,
              task_t<void> (TOwner::*method) (const TEvent &, const publish_message_context_t &),
              handler_options_t options = {})
    {
        return add_context_task_member_handler<TOwner, TEvent, publish_message_context_t> (
          std::move (channel_name), {}, handler_kind_t::event, method, std::move (options));
    }

    template <typename TFilter> handler_registry_t &use_filter ()
    {
        return add_filter ([] (service_provider_t &services, serializer_registry_t &,
                               const handler_filter_context_t &context,
                               handler_next_t next) -> task_t<void> {
            auto &filter = detail::create_dispatch_instance<TFilter> (services);
            return filter.invoke (context, std::move (next));
        });
    }

    handler_registry_t &add_filter (filter_invoker_t filter);
    handler_registry_t &observe_failures (failure_observer_t observer);

    const handler_descriptor_t *find (std::string_view channel_name,
                                      std::string_view packet_name) const;
    const handler_descriptor_t *find (std::string_view channel_name,
                                      std::string_view topic,
                                      std::string_view packet_name) const;
    result_t<zlink::message_t> invoke (std::string_view channel_name,
                                       std::string_view packet_name,
                                       service_provider_t &services,
                                       serializer_registry_t &serializers,
                                       const zlink::message_t &message,
                                       const detail::inbound_message_context_t &inbound = {}) const;
    result_t<zlink::message_t> invoke (std::string_view channel_name,
                                       std::string_view topic,
                                       std::string_view packet_name,
                                       service_provider_t &services,
                                       serializer_registry_t &serializers,
                                       const zlink::message_t &message,
                                       const detail::inbound_message_context_t &inbound = {}) const;

  private:
    friend class detail::channel_runtime_t;
    friend struct detail::handler_entry_t;

    using internal_invoker_t =
      std::function<task_t<zlink::message_t> (service_provider_t &,
                                              serializer_registry_t &,
                                              const zlink::message_t &,
                                              const detail::inbound_message_context_t &,
                                              encoded_payload_t *)>;

    static zlink::message_t retain_handler_reply (encoded_payload_t payload,
                                                  encoded_payload_t *serialized_reply);

    using terminal_invoker_t = std::function<task_t<zlink::message_t> ()>;

    task_t<zlink::message_t> invoke_filters_async (handler_dispatch_kind_t dispatch_kind,
                                                   service_provider_t &services,
                                                   serializer_registry_t &serializers,
                                                   const message_context_t &context,
                                                   terminal_invoker_t terminal) const;

    task_t<zlink::message_t>
    invoke_async (std::string_view channel_name,
                  std::string_view topic,
                  std::string_view packet_name,
                  service_provider_t &services,
                  serializer_registry_t &serializers,
                  const zlink::message_t &message,
                  const detail::inbound_message_context_t &inbound = {}) const;

    task_t<zlink::message_t>
    invoke_on_handler_executor (std::string channel_name,
                                std::string topic,
                                std::string packet_name,
                                service_provider_t &services,
                                serializer_registry_t &serializers,
                                zlink::message_t message,
                                detail::inbound_message_context_t inbound,
                                std::shared_ptr<encoded_payload_t> serialized_reply = {}) const;

    template <typename TOwner, typename TPayload>
    handler_registry_t &add_void_member_handler (std::string channel_name,
                                                 std::string topic,
                                                 handler_kind_t kind,
                                                 void (TOwner::*method) (const TPayload &),
                                                 handler_options_t options)
    {
        const auto packet = options.packet_name.value_or (detail::message_name<TPayload> ());
        auto codecs = std::make_shared<detail::handler_codec_plan_t<TPayload, void>> ();
        return add_handler (
          {std::move (channel_name), std::move (topic), packet, kind, options.execution,
           std::type_index (typeid (TOwner)), std::type_index (typeid (TPayload))},
          [method, codecs] (service_provider_t &services, serializer_registry_t &serializers,
                            const zlink::message_t &message,
                            const detail::inbound_message_context_t &inbound,
                            encoded_payload_t *) -> task_t<zlink::message_t> {
              try {
                  auto &owner = detail::create_dispatch_instance<TOwner> (services);
                  auto payload = codecs->deserialize (serializers, message,
                                                      inbound.message.content_type.value_or (""));
                  (owner.*method) (payload);
                  return task_t<zlink::message_t> (
                    result_t<zlink::message_t>::success (zlink::message_t{}));
              }
              catch (...) {
                  return task_t<zlink::message_t> (
                    detail::current_exception_result<zlink::message_t> ());
              }
          },
          [codecs] (serializer_registry_t &serializers) { codecs->bind (serializers); });
    }

    template <typename TOwner, typename TPayload>
    handler_registry_t &add_task_member_handler (std::string channel_name,
                                                 std::string topic,
                                                 handler_kind_t kind,
                                                 task_t<void> (TOwner::*method) (const TPayload &),
                                                 handler_options_t options)
    {
        const auto packet = options.packet_name.value_or (detail::message_name<TPayload> ());
        auto codecs = std::make_shared<detail::handler_codec_plan_t<TPayload, void>> ();
        return add_handler (
          {std::move (channel_name), std::move (topic), packet, kind, options.execution,
           std::type_index (typeid (TOwner)), std::type_index (typeid (TPayload))},
          [method, codecs] (service_provider_t &services, serializer_registry_t &serializers,
                            const zlink::message_t &message,
                            const detail::inbound_message_context_t &inbound,
                            encoded_payload_t *) -> task_t<zlink::message_t> {
              try {
                  auto &owner = detail::create_dispatch_instance<TOwner> (services);
                  auto payload = codecs->deserialize (serializers, message,
                                                      inbound.message.content_type.value_or (""));
                  co_await (owner.*method) (payload);
                  co_return result_t<zlink::message_t>::success (zlink::message_t{});
              }
              catch (...) {
                  co_return detail::current_exception_result<zlink::message_t> ();
              }
          },
          [codecs] (serializer_registry_t &serializers) { codecs->bind (serializers); });
    }

    /// Projects the exact context type the handler declared out of the inbound carrier so the
    /// public context structs never have to be downcast.
    template <typename TContext>
    static TContext project_context (const detail::inbound_message_context_t &inbound)
    {
        if constexpr (std::is_same_v<TContext, publish_message_context_t>) {
            return inbound.as_publish_context ();
        } else {
            return inbound.message;
        }
    }

    template <typename TOwner, typename TPayload, typename TContext>
    handler_registry_t &add_context_void_member_handler (std::string channel_name,
                                                         std::string topic,
                                                         handler_kind_t kind,
                                                         void (TOwner::*method) (const TPayload &,
                                                                                 const TContext &),
                                                         handler_options_t options)
    {
        const auto packet = options.packet_name.value_or (detail::message_name<TPayload> ());
        handler_descriptor_t descriptor{std::move (channel_name),
                                        std::move (topic),
                                        packet,
                                        kind,
                                        options.execution,
                                        std::type_index (typeid (TOwner)),
                                        std::type_index (typeid (TPayload))};
        auto codecs = std::make_shared<detail::handler_codec_plan_t<TPayload, void>> ();
        return add_handler (
          std::move (descriptor),
          [method, codecs] (service_provider_t &services, serializer_registry_t &serializers,
                            const zlink::message_t &message,
                            const detail::inbound_message_context_t &inbound,
                            encoded_payload_t *) -> task_t<zlink::message_t> {
              try {
                  auto &owner = detail::create_dispatch_instance<TOwner> (services);
                  auto payload = codecs->deserialize (serializers, message,
                                                      inbound.message.content_type.value_or (""));
                  (owner.*method) (payload, project_context<TContext> (inbound));
                  return task_t<zlink::message_t> (
                    result_t<zlink::message_t>::success (zlink::message_t{}));
              }
              catch (...) {
                  return task_t<zlink::message_t> (
                    detail::current_exception_result<zlink::message_t> ());
              }
          },
          [codecs] (serializer_registry_t &serializers) { codecs->bind (serializers); });
    }

    template <typename TOwner, typename TPayload, typename TContext>
    handler_registry_t &add_context_task_member_handler (
      std::string channel_name,
      std::string topic,
      handler_kind_t kind,
      task_t<void> (TOwner::*method) (const TPayload &, const TContext &),
      handler_options_t options)
    {
        const auto packet = options.packet_name.value_or (detail::message_name<TPayload> ());
        handler_descriptor_t descriptor{std::move (channel_name),
                                        std::move (topic),
                                        packet,
                                        kind,
                                        options.execution,
                                        std::type_index (typeid (TOwner)),
                                        std::type_index (typeid (TPayload))};
        auto codecs = std::make_shared<detail::handler_codec_plan_t<TPayload, void>> ();
        return add_handler (
          std::move (descriptor),
          [method, codecs] (service_provider_t &services, serializer_registry_t &serializers,
                            const zlink::message_t &message,
                            const detail::inbound_message_context_t &inbound,
                            encoded_payload_t *) -> task_t<zlink::message_t> {
              try {
                  auto &owner = detail::create_dispatch_instance<TOwner> (services);
                  auto payload = codecs->deserialize (serializers, message,
                                                      inbound.message.content_type.value_or (""));
                  co_await (owner.*method) (payload, project_context<TContext> (inbound));
                  co_return result_t<zlink::message_t>::success (zlink::message_t{});
              }
              catch (...) {
                  co_return detail::current_exception_result<zlink::message_t> ();
              }
          },
          [codecs] (serializer_registry_t &serializers) { codecs->bind (serializers); });
    }

    handler_registry_t &
    add_handler (handler_descriptor_t descriptor,
                 internal_invoker_t invoker,
                 std::function<void (serializer_registry_t &)> bind_codecs = {});
    void bind_codecs (serializer_registry_t &serializers);
    friend class app_t;
    void emit_failure (const handler_descriptor_t &descriptor,
                       const framework_exception_t &error) const;

    friend class detail::route_handler_invoker_t;
    friend void detail::cancel_handler_waits (handler_registry_t &) noexcept;

    std::unique_ptr<detail::handler_registry_state_t> _state;
};

} // namespace zlink::framework
