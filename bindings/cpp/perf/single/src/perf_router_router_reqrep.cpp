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
    const auto target = configure_router (replier, "SERVER");
    configure_router (requester, "CLIENT");
    requester.options ().connect_routing_id (target);
    setup_connected_pair (replier, requester, transport, pattern, true, true);
    check_router_route (requester, replier, target);

    measurement.report_socket ("requester", requester);
    measurement.report_socket ("replier", replier);
    return run_reqrep (measurement, pattern, transport, lib, requester, replier,
                       [&requester, &target] { return requester.request (target); });
}
} // namespace

int main (int argc, char **argv)
{
    return perf::single::run_standard_bench_main (argc, argv, pattern, run);
}
