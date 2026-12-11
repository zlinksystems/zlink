/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/Contracts/Messaging/message.hpp>

#include <memory>
#include <optional>

namespace zlink::framework::runtime::protocol
{
struct application_payload_t;

struct operation_reply_t
{
    operation_reply_t (zlink::message_t head, std::optional<application_payload_t> application);

    zlink::message_t head;
    std::shared_ptr<application_payload_t> application;
};
}
