#include "../common/perf_single_common.hpp"
#include "../common/perf_single_router.hpp"

namespace
{
using namespace perf::single;
constexpr char pattern[] = "ROUTER_ROUTER";

bool run (const std::string &transport, size_t size, const std::string &lib)
{
    zlink::context_t context;
    configure_context (context);
    zlink::router_socket_t sender (context);
    zlink::router_socket_t receiver (context);
    const auto target = configure_router (receiver, "ROUTER1");
    configure_router (sender, "ROUTER2");
    sender.options ().connect_routing_id (target);
    setup_connected_pair (receiver, sender, transport, pattern, true, true);
    check_router_route (sender, receiver, target);

    measurement_t measurement (size);
    measurement.report_socket ("sender", sender);
    measurement.report_socket ("receiver", receiver);
    return run_one_way<zlink::received_t> (
      measurement, pattern, transport, lib, receiver,
      [&sender, &target] (zlink::message_t payload, bool multipart) {
          with_payload (sender.send (target), std::move (payload), multipart).submit ();
      },
      [&receiver] (zlink::received_t &message, zlink::recv_flags_t flags) {
          return receiver.recv (message, flags);
      });
}
} // namespace

int main (int argc, char **argv)
{
    return perf::single::run_standard_bench_main (argc, argv, pattern, run);
}
