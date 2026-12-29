/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"

#include <zlink/framework/contracts/detail/message_name.hpp>

#include <chrono>
#include <optional>
#include <string>
#include <typeindex>

namespace zlink::framework::runtime::messaging
{

std::string format_utc_deadline (std::chrono::system_clock::time_point deadline);

class client_call_codec_t
{
  public:
    envelope_header_t
    create_envelope (message_kind_t kind,
                     std::string channel_name,
                     std::string message_name,
                     std::chrono::milliseconds timeout = std::chrono::milliseconds (0),
                     std::optional<std::string> topic = std::nullopt,
                     std::optional<std::string> source = std::nullopt,
                     std::string content_type = zlink::detail::json_profile::content_type) const;

    envelope_header_t create_envelope_view (
      message_kind_t kind,
      std::string_view channel_name,
      std::string_view message_name,
      std::chrono::milliseconds timeout = std::chrono::milliseconds (0),
      std::string_view content_type = zlink::detail::json_profile::content_type) const;

    message_parts_t encode_payload_parts (envelope_header_t &&header,
                                          serialized_payload_t serialized) const
    {
        header.content_type = std::move (serialized.content_type);
        return encode_payload_parts (header, std::move (serialized.payload), header.content_type);
    }

    message_parts_t encode_payload_parts (const envelope_header_t &header,
                                          encoded_payload_t payload,
                                          std::string_view content_type) const;

    message_parts_t
    encode_payload_parts (envelope_header_t &&header,
                          encoded_payload_t payload,
                          std::shared_ptr<const detail::request_type_plan_t> type,
                          std::shared_ptr<const std::string> channel_fields = {}) const;
    message_parts_t
    encode_service_payload_parts (envelope_header_t &&header,
                                  encoded_payload_t payload,
                                  std::shared_ptr<const detail::request_type_plan_t> type,
                                  std::shared_ptr<const std::string> channel_fields = {}) const;

    template <typename TEncodePayload>
    message_parts_t encode_node_send_parts (const std::string &channel_name,
                                            const std::string &packet_name,
                                            const zlink::routing_id_t &target_node_rid,
                                            const std::map<std::string, std::string> &metadata,
                                            const dispatch_options_t &dispatch,
                                            serializer_registry_t &serializers,
                                            TEncodePayload &&encode_payload) const
    {
        envelope_header_t header{.kind = message_kind_t::command,
                                 .channel_name = header_text_t::view (channel_name),
                                 .message_name = header_text_t::view (packet_name),
                                 .content_type = {}};
        header.metadata = metadata;
        if (detail::message_flow_tracer_t (dispatch).enabled_for (message_flow_outcome_t::sent)) {
            detail::message_flow_tracer_t (dispatch).trace (message_flow_outcome_t::sent, [&] {
                return message_flow_event_t{message_flow_outcome_t::sent,
                                            dispatch_error_surface_t::route_mesh_channel,
                                            dispatch_message_kind_t::send,
                                            packet_name,
                                            channel_name,
                                            std::nullopt,
                                            header.correlation_id,
                                            target_node_rid.to_string (),
                                            std::nullopt,
                                            std::nullopt,
                                            std::nullopt};
            });
        }
        return encode_payload_parts (std::move (header), encode_payload (serializers));
    }

    template <typename TMessage>
    message_parts_t encode_envelope_parts (const envelope_header_t &header,
                                           const TMessage &message,
                                           const serializer_registry_t &serializers) const
    {
        return _codec.encode_parts (header, message, serializers);
    }

    template <typename TReply>
    result_t<TReply> decode_envelope_reply (const message_parts_t &reply,
                                            const serializer_registry_t &serializers,
                                            const std::string &empty_message,
                                            const std::string &error_message,
                                            const std::string &operation_name) const
    {
        if (reply.size () == 0) {
            return result_t<TReply>::failure (framework_error_kind_t::protocol_error,
                                              empty_message);
        }
        /* Reply flow fields are never consumed here (the requester keeps its
         * ambient submit flow) — skip their validation/materialization. */
        auto header = _codec.decode_header_view (reply, false);
        if (!header) {
            return result_t<TReply>::failure (detail::failure_kind (header),
                                              header.error () ? header.error ()->what ()
                                                              : error_message);
        }
        if (header.value ().kind == message_kind_t::error) {
            const auto error = _failure_mapper.error_header_exception (
              header.value ().error_code.value_or ("request_failed"),
              header.value ().error_message.value_or (error_message), operation_name);
            return detail::result_access_t::failure<TReply> (error);
        }
        auto body = _codec.decode_body_view (reply);
        if (!body) {
            return result_t<TReply>::failure (detail::failure_kind (body),
                                              body.error () ? body.error ()->what ()
                                                            : "Reply body is missing.");
        }
        try {
            return result_t<TReply>::success (
              serializers.get<TReply> ().deserialize (body.value ()));
        }
        catch (const framework_exception_t &) {
            return detail::result_access_t::failure<TReply> (std::current_exception ());
        }
    }

  private:
    envelope_codec_t _codec;
    request_failure_mapper_t _failure_mapper;
};

} // namespace zlink::framework::runtime::messaging
