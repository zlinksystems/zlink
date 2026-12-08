#include "../server/receive_buffer_warning.hpp"

#include <cstdio>
#include <cstdlib>
#include <string>

namespace {

void require(bool condition, const char *message)
{
    if (!condition) {
        std::fprintf(stderr, "FAIL: %s\n", message);
        std::abort();
    }
}

} // namespace

int main()
{
    const int requested = 4 * 1024 * 1024;
    const std::string warning = zlink_udp::ReceiveBufferWarning(requested, 425984);
    require(warning.find("requested=4194304 actual=425984") != std::string::npos,
            "warning must report requested and actual receive buffer sizes");
    require(warning.find("net.core.rmem_max=8388608") != std::string::npos,
            "warning must include the Linux sysctl guidance");

    require(zlink_udp::ReceiveBufferWarning(requested, requested).empty(),
            "full receive buffer must not produce a warning");
    require(zlink_udp::ReceiveBufferWarning(requested, requested * 2).empty(),
            "larger receive buffer must not produce a warning");
    require(zlink_udp::ReceiveBufferWarning(requested, -1).empty(),
            "failed receive buffer query must not produce a warning");
}
