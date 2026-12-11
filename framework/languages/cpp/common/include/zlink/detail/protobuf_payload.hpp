/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/Contracts/Messaging/message.hpp>

#include <google/protobuf/message_lite.h>

#include <cstddef>
#include <limits>
#include <new>
#include <span>
#include <stdexcept>
#include <string>

namespace zlink::detail::protobuf
{
inline zlink::message_t serialize_protobuf (const google::protobuf::MessageLite &value)
{
    const auto size = value.ByteSizeLong ();
    if (size > static_cast<std::size_t> (std::numeric_limits<int>::max ()))
        throw std::length_error ("protobuf payload exceeds serializer size limit");
    auto message = zlink::message_t::allocate (size);
    if (!message.valid ())
        throw std::bad_alloc ();
    if (!value.SerializeToArray (message.data (), static_cast<int> (size)))
        throw std::runtime_error ("protobuf codec failed to serialize "
                                  + std::string (value.GetTypeName ()));
    return message;
}

inline void parse_protobuf (google::protobuf::MessageLite &value,
                            std::span<const std::byte> bytes)
{
    if (bytes.size () > static_cast<std::size_t> (std::numeric_limits<int>::max ())
        || !value.ParseFromArray (bytes.data (), static_cast<int> (bytes.size ())))
        throw std::runtime_error ("protobuf codec failed to parse "
                                  + std::string (value.GetTypeName ()));
}
} // namespace zlink::detail::protobuf
