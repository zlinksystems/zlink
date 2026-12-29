/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <type_traits>

// The connector core can check the declared type without linking a Protobuf runtime.
namespace google::protobuf
{
class MessageLite;
}

namespace zlink::detail
{
template <typename T>
inline constexpr bool protobuf_message = std::is_base_of_v<google::protobuf::MessageLite, T>;
} // namespace zlink::detail
