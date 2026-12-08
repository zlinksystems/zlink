#include "../common/perf_single_common.hpp"

namespace
{
using namespace perf::single;
constexpr char pattern[] = "PUBSUB";

bool run (const std::string &transport, size_t size, const std::string &lib)
{
    zlink::context_t context;
    configure_context (context);
    zlink::pub_socket_t sender (context);
    zlink::sub_socket_t receiver (context);
    sender.options ().no_drop (pubsub_no_drop ());
    receiver.set_subscription (std::string ());
    setup_connected_pair (sender, receiver, transport, pattern);
    settle_pubsub (receiver);

    measurement_t measurement (size);
    measurement.report_socket ("sender", sender);
    measurement.report_socket ("receiver", receiver);
    return run_one_way<zlink::topic_message_t> (
      measurement, pattern, transport, lib,
      [&sender] (zlink::message_t payload, bool multipart) {
          auto publish = with_payload (sender.publish ("bench"), std::move (payload), multipart);
          require (std::move (publish).submit (), "publish was backpressured");
      },
      receive_from (receiver, &zlink::sub_socket_t::subscribe));
}
} // namespace

int main (int argc, char **argv)
{
    return perf::single::run_standard_bench_main (argc, argv, pattern, run);
}
