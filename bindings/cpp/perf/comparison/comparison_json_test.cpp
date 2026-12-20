/* SPDX-License-Identifier: MPL-2.0 */
#include "comparison_wire.hpp"

int main ()
{
    using namespace perf::comparison;
    const std::string payload = payload_pattern (1024);
    stream_request_t request (identity_t{"run", "cell", "warmup", 3, 0}, payload);
    for (const auto phase : {"warmup", "measured"}) {
        const bool warmup = std::string_view (phase) == "warmup";
        const identity_t id{"run", "cell", phase, 3, warmup ? 7u : 8u};
        const int64_t sent = warmup ? 101 : 202;
        json_t fresh;
        id.encode (fresh);
        fresh.text ("sentTicks", std::to_string (sent));
        fresh.text ("clockDomainId", clock_domain);
        fresh.null ("returnSpotId");
        fresh.null ("returnChannel");
        fresh.payload (payload);
        request.set_phase (phase, id.reset ());
        if (request.serialize (id, sent) != fresh.serialize ())
            throw std::runtime_error ("binding comparison request JSON changed");
    }
}
