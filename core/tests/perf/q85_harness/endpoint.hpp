// SPDX-License-Identifier: MPL-2.0

#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

namespace q85
{
constexpr uint16_t header_size = 16;
constexpr size_t unreliable_size = 32;
constexpr size_t reliable_size = 48;
using payload_t = std::array<uint8_t, reliable_size>;

struct frame_t
{
    bool reliable;
    uint64_t seq;
    uint64_t sent_us;
};

frame_t decode_payload_header (bool reliable_, const uint8_t *header_);

inline void require (bool ok_, std::string_view message_)
{
    if (!ok_)
        throw std::runtime_error (std::string (message_));
}

// poll drives transports that need caller progress and delivers one complete frame.
// It returns false when no frame is available. Setup and unexpected disconnects throw.
class endpoint_t
{
  public:
    virtual ~endpoint_t () = default;
    virtual bool ready () const = 0;
    virtual bool send (bool reliable_, const payload_t &payload_) = 0;
    virtual bool poll (frame_t &frame_) = 0;
};

std::unique_ptr<endpoint_t> open_endpoint (uint16_t port_, const std::string &cert_,
                                           const std::string &key_);
}
