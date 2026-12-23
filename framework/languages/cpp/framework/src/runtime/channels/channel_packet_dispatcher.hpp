/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/channels/channel_runtime.hpp"
#include "runtime/client_server/client_server_dispatch_queue.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/messaging/envelope_codec.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>

#include <chrono>
#include <functional>
#include <optional>

namespace zlink::framework::detail
{

/// Receives the outcome of one channel record. The header is null when the wire header was unreadable.
using channel_completion_t =
  std::function<void (const result_t<runtime::messaging::message_parts_t> &,
                      const runtime::messaging::envelope_header_t *)>;

class channel_packet_dispatcher_t
{
  public:
    explicit channel_packet_dispatcher_t (channel_runtime_t runtime);

    result_t<runtime::messaging::message_parts_t> dispatch_server_message (
      std::string channel_name,
      runtime::messaging::message_parts_t parts,
      service_provider_t &services,
      serializer_registry_t &serializers,
      const handler_registry_t &handlers,
      std::function<void ()> before_application_handler = {},
      std::chrono::system_clock::time_point received_at = std::chrono::system_clock::now ()) const;

    task_t<runtime::messaging::message_parts_t> dispatch_server_message_in_handler (
      std::string channel_name,
      runtime::messaging::message_parts_t &&parts,
      service_provider_t &services,
      serializer_registry_t &serializers,
      const handler_registry_t &handlers,
      std::function<void ()> before_application_handler = {},
      std::optional<service_scope_t> scope = {},
      runtime::offload_executor_t *executor = nullptr,
      channel_completion_t complete = {},
      std::chrono::system_clock::time_point received_at = std::chrono::system_clock::now ()) const;

    struct client_server_dispatch_sink_t
    {
        void *context = nullptr;
        void (*complete) (void *context,
                          std::optional<zlink::routing_id_t> &&routing_id,
                          std::optional<zlink::reply_token_t> &&reply_token,
                          const result_t<runtime::messaging::message_parts_t> &result,
                          const runtime::messaging::envelope_header_t &request_header) = nullptr;
    };

    void dispatch_client_server_message_in_handler (
      const std::string &channel_name,
      runtime::messaging::envelope_header_t &&header,
      zlink::message_t &&body,
      service_provider_t &services,
      serializer_registry_t &serializers,
      const handler_registry_t &handlers,
      runtime::application_job_queue_t::permit_t &&permit,
      runtime::client_server::client_server_dispatch_queue_t::active_guard_t &&active,
      std::optional<zlink::routing_id_t> &&routing_id,
      std::optional<zlink::reply_token_t> &&reply_token,
      std::optional<service_scope_t> &&scope,
      runtime::offload_executor_t *executor,
      client_server_dispatch_sink_t sink,
      std::chrono::system_clock::time_point received_at,
      std::optional<payload_slice_t> payload = std::nullopt) const;

  private:
    channel_runtime_t _runtime;
};

} // namespace zlink::framework::detail
