#include "../common/perf_single_reqrep.hpp"

namespace
{
using namespace perf::single;
constexpr char pattern[] = "DEALER_ROUTER_REQREP";

bool run (const std::string &transport, size_t size, const std::string &lib)
{
    measurement_t measurement (size, measurement_kind::request_reply);
    zlink::context_t context;
    configure_context (context);
    zlink::dealer_socket_t requester (context);
    zlink::router_socket_t replier (context);
    configure_router (replier, "SERVER");
    setup_connected_pair (replier, requester, transport, pattern, true);

    measurement.report_socket ("requester", requester);
    measurement.report_socket ("replier", replier);
    return run_reqrep (measurement, pattern, transport, lib, requester, replier,
                       [&requester] { return requester.request (); });
}
} // namespace

int main (int argc, char **argv)
{
    return perf::single::run_standard_bench_main (argc, argv, pattern, run);
}
