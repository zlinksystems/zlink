#pragma once

// The latest-per-channel queue moved to Core's transport-neutral STREAM layer (#6860).
// UDP keeps its zlink_udp names through these aliases.
#include "../../src/runtime/sockets/stream/unreliable_channel_queue.hpp"

#include <cstddef>

namespace zlink_udp {
using zlink::unreliable::MaxPayloadBytes;
// Leave room for message, connection and reliable headers in a 1200-byte packet.
static constexpr size_t InlinePayloadBytes = 900;

using zlink::unreliable::ChannelClockMilliseconds;
using zlink::unreliable::ChannelMetrics;
using zlink::unreliable::UnreliableFrame;
using zlink::unreliable::ChannelLayer;
}
