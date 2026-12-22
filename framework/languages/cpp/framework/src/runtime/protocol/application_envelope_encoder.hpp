/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/dispatch/execution.hpp>

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace zlink::framework::runtime::messaging
{
class envelope_codec_t;
}

namespace zlink::framework::runtime::protocol
{
using service_head_writer_t = std::function<zlink::message_t (std::size_t)>;

class application_envelope_encoder_t
{
  public:
    zlink::message_t encode_service_payload (const service_head_writer_t &write_head = {}) const;

  private:
    friend class messaging::envelope_codec_t;
    struct state_t;
    explicit application_envelope_encoder_t (std::shared_ptr<const state_t> state) :
        _state (std::move (state))
    {
    }

    std::shared_ptr<const state_t> _state;
};
} // namespace zlink::framework::runtime::protocol
