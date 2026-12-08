#pragma once

#include <cstdio>
#include <string>

namespace zlink_udp {

inline std::string ReceiveBufferWarning(int requested, int actual)
{
    if (actual < 0 || actual >= requested)
        return {};

    char message[256];
    std::snprintf(message, sizeof(message),
                  "WARNING: UDP SO_RCVBUF is below requested size: requested=%d actual=%d; "
                  "increase with `sysctl -w net.core.rmem_max=8388608` (Linux doubles SO_RCVBUF)\n",
                  requested, actual);
    return message;
}

} // namespace zlink_udp
