/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/application_payload.hpp"
#include "service-wire-v1.pb.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace zlink::framework::runtime::protocol
{
namespace pb = ::zlink::framework::service::v1;

struct reply_header_t
{
    std::uint64_t correlation;
    std::uint32_t terminal_result = pb::REQUEST_TERMINAL_RESULT_OK;
    std::uint32_t failure_code = pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED;
    bool bound_session_replied = false;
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

struct user_spot_create_reply_t
{
    reply_header_t header;
    pb::UserSpotCreateResult result = pb::USER_SPOT_CREATE_RESULT_REJECTED;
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

enum class actor_join_result_t : std::uint32_t
{
    accepted = 0,
    rejected = 1
};

/* service-wire-v1.schema.json: spot-ref (spotId text8 + objectGeneration
 * nonzero-u64). Named distinctly from
 * zlink::framework::detail::actor_join_reply_t (contracts/actors/actor.hpp),
 * an unrelated local actor-admission type this struct must not be confused
 * with. */
struct actor_join_reply_spot_ref_t
{
    std::string spot_id;
    std::uint64_t object_generation = 0;

    friend bool operator== (const actor_join_reply_spot_ref_t &,
                            const actor_join_reply_spot_ref_t &) = default;
};

/* service-wire-v1.schema.json: actor-join-reply-tail (reply(20) tail for
 * originalOperationKind actorJoin). Accepted case requires spot,
 * membership_epoch (nonzero) and receive_chunk_limit_bytes (bounded by
 * relocationChunkBytes); rejected case carries an optional spot. */
struct actor_join_reply_tail_t
{
    reply_header_t header;
    actor_join_result_t join_result = actor_join_result_t::rejected;
    std::optional<actor_join_reply_spot_ref_t> spot;
    std::uint64_t membership_epoch = 0;
    std::uint32_t receive_chunk_limit_bytes = 0;
};

using operation_reply_value_t = std::variant<std::monostate,
                                             reply_header_t,
                                             stream_bind_reply_t,
                                             user_spot_create_reply_t,
                                             actor_create_reply_t,
                                             user_spot_close_reply_t,
                                             actor_join_reply_tail_t>;

struct operation_reply_t
{
    operation_reply_value_t value;
    std::optional<application_payload_t> application;
};

}
