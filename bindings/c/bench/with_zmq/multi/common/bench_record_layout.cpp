#include <zlink/message/api.h>
// Both C headers export the same legacy errno macro names.
#undef EFSM
#undef ENOCOMPATPROTO
#undef ETERM
#undef EMTHREAD
#include <zmq.h>
#include "perf_multi_metric_header.hpp"
#include "perf_stream_common.hpp"
#include <iostream>

int main ()
{
    int major, minor, patch;
    zmq_version (&major, &minor, &patch);
    std::cout << major << '.' << minor << '.' << patch << ' ' << sizeof (zlink_msg_t) << ' '
              << perf_multi_metric::header_size () << ' ' << sizeof (PERF_TOPIC) - 1 << ' '
              << perf_stream_common::k_stream_packet_prefix_size
                   + perf_stream_common::k_stream_msg_name_size
              << std::endl;
}
