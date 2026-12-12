/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace zlink::framework::runtime::protocol
{
struct reply_header_t
{
    std::uint64_t correlation;
    std::uint32_t terminal_result;
    std::uint32_t failure_code;
};

struct stream_bind_reply_tail_t
{
    std::uint64_t binding_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    std::optional<std::string> rejection_message;
    friend bool operator== (const stream_bind_reply_tail_t &,
                            const stream_bind_reply_tail_t &) = default;
};
struct stream_bind_reply_t
{
    reply_header_t header;
    std::optional<stream_bind_reply_tail_t> binding;
};

enum class user_spot_create_result_t : std::uint8_t
{
    existing = 1,
    created = 2,
    rejected = 3
};

struct user_spot_create_reply_t
{
    reply_header_t header;
    user_spot_create_result_t result = user_spot_create_result_t::rejected;
    std::string spot_id;
    std::uint64_t object_generation = 0;
};

enum class actor_create_result_t : std::uint8_t
{
    existing = 1,
    created = 2,
    rejected = 3
};

struct actor_create_reply_t
{
    reply_header_t header;
    actor_create_result_t result = actor_create_result_t::rejected;
    std::vector<std::uint8_t> node_routing_id;
    std::string actor_id;
    std::uint64_t object_generation = 0;
};

struct user_spot_close_reply_t
{
    reply_header_t header;
    bool closed = false;
};

}
