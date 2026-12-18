/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_CPP_RUNTIME_NATIVE_SUBSCRIPTION_READER_HPP_INCLUDED
#define ZLINK_CPP_RUNTIME_NATIVE_SUBSCRIPTION_READER_HPP_INCLUDED

#include <Runtime/Core/routing_id_access.hpp>
#include <Runtime/Native/native_receive.hpp>

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/topic_message.hpp>

#include <array>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

namespace zlink
{
namespace detail
{

struct topic_message_access_t
{
    static void replace (topic_message_t &message_out_,
                         std::optional<routing_id_t> source_,
                         std::string_view topic_,
                         std::span<zlink_msg_t> parts_)
    {
        recv_envelope_t::adopt_parts (message_out_._parts, parts_.data (), parts_.size ());
        message_out_._topic.assign (topic_);
        message_out_._routing_id = std::move (source_);
    }
};

inline std::optional<routing_id_t>
optional_native_routing_id (const zlink_routing_id_t *routing_id_)
{
    return routing_id_ && routing_id_->size > 0
             ? std::optional<routing_id_t> (native_routing_id (*routing_id_))
             : std::nullopt;
}

inline routing_id_t routing_id_or_empty (const zlink_routing_id_t *routing_id_)
{
    return routing_id_ && routing_id_->size > 0 ? native_routing_id (*routing_id_)
                                                : unchecked_empty_routing_id ();
}

template <typename ReceiveMessage>
[[nodiscard]] int read_subscription_message (topic_message_t &message_out_,
                                             ReceiveMessage &&receive_message_)
{
    std::array<char, 256> inline_topic;
    std::vector<char> overflow_topic;
    std::span<char> topic_buffer = inline_topic;
    std::array<zlink_msg_t, native_part_stack_capacity> inline_parts;
    std::vector<zlink_msg_t> overflow_parts;
    std::span<zlink_msg_t> native_parts = inline_parts;
    const zlink_routing_id_t *source_rid = nullptr;
    size_t topic_length = 0;
    size_t part_count = 0;
    int rc = ZLINK_RECV_INTERNAL_ERROR;

    for (;;) {
        rc = receive_message_ (
          &source_rid, topic_buffer.data (), topic_buffer.size (), &topic_length,
          native_parts.data (), native_parts.size (), &part_count);
        if (rc != ZLINK_RECV_BUFFER_TOO_SMALL)
            break;
        if (topic_length <= topic_buffer.size () && part_count <= native_parts.size ()) {
            errno = EPROTO;
            return -1;
        }
        if (topic_length > topic_buffer.size ()) {
            overflow_topic.resize (topic_length);
            topic_buffer = overflow_topic;
        }
        if (part_count > native_parts.size ()) {
            overflow_parts.resize (part_count);
            native_parts = overflow_parts;
        }
    }

    if (rc != ZLINK_RECV_OK)
        return rc;
    if (part_count == 0 || part_count > native_parts.size ()
        || topic_length > topic_buffer.size ()) {
        if (part_count <= native_parts.size ())
            close_message_array (native_parts.data (), part_count);
        errno = EPROTO;
        return -1;
    }

    try {
        topic_message_access_t::replace (
          message_out_, optional_native_routing_id (source_rid),
          std::string_view (topic_buffer.data (), topic_length), native_parts.first (part_count));
    }
    catch (...) {
        close_message_array (native_parts.data (), part_count);
        message_out_.close ();
        throw;
    }
    close_message_array (native_parts.data (), part_count);
    return 0;
}

} // namespace detail
} // namespace zlink

#endif
