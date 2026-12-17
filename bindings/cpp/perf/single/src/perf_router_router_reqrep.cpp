#include "../common/perf_single_reqrep.hpp"

namespace
{
using namespace perf::single;
constexpr char pattern[] = "ROUTER_ROUTER_REQREP";

bool run (const std::string &transport, size_t size, const std::string &lib)
{
    measurement_t measurement (size, measurement_kind::request_reply);
    zlink::context_t context;
    configure_context (context);
    zlink::router_socket_t requester (context);
    zlink::router_socket_t replier (context);
    configure_route (requester, replier);
    setup_connected_pair (replier, requester, transport, pattern, true, true);

    measurement.report_socket ("sender", requester);
    measurement.report_socket ("receiver", replier);
    return run_reqrep (measurement, pattern, transport, lib, requester, replier,
                       [&requester] { return requester.request (receiver_id); });
}
} // namespace

int main (int argc, char **argv)
{
    return perf::single::run_standard_bench_main (argc, argv, pattern, run);
}
