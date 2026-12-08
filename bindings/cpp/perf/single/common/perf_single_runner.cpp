#include "perf_single_common.hpp"

#include <charconv>
#include <iostream>
#include <limits>
#include <string_view>

namespace perf::single
{

int run_standard_bench_main (int argc, char **argv, const char *pattern, run_fn_t run)
{
    const bool show_settings = argc == 2 && std::string_view (argv[1]) == "--single-settings";
    if (argc != 4 && !show_settings) {
        std::cerr << "usage: <lib_name> <transport> <size>\n";
        return 1;
    }

    try {
        if (show_settings) {
            const auto sndtimeo = single_send_timeout ();
            const auto rcvtimeo = batch_receive_timeout ();
            const auto pubsub_rcvtimeo = batch_receive_timeout (true);
            std::cout << SINGLE_WARMUP_MS.count () << ',' << sndtimeo.count () << ','
                      << rcvtimeo.count () << ',' << pubsub_rcvtimeo.count () << '\n';
            return 0;
        }

        const std::string lib = argv[1];
        const std::string transport = argv[2];
#ifdef _WIN32
        if (transport == "ipc") {
            std::cout << "SKIP," << lib << ',' << pattern << ',' << transport << ",Windows ipc\n";
            return 0;
        }
#endif
        const std::string_view size_arg = argv[3];
        size_t size = 0;
        const auto end = size_arg.data () + size_arg.size ();
        const auto parsed = std::from_chars (size_arg.data (), end, size);
        if (parsed.ec != std::errc () || parsed.ptr != end || size < perf_single_metric::header_size ()
            || size > std::numeric_limits<uint32_t>::max ()) {
            std::cerr << "invalid payload size for the metric header\n";
            return 1;
        }

        if (transport != "tcp" && transport != "inproc"
            && !((transport == "ipc" || transport == "tls" || transport == "ws"
                  || transport == "wss") && zlink::has (transport))) {
            std::cout << "UNSUPPORTED," << lib << ',' << pattern << ',' << transport << '\n';
            return 0;
        }
        return run (transport, size, lib) ? 0 : 1;
    }
    catch (const zlink::binding_error_t &error) {
        std::cerr << pattern << ": " << error.what () << " (errno "
                  << error.internal_errno () << ")\n";
    }
    catch (const std::exception &error) {
        std::cerr << pattern << ": " << error.what () << '\n';
    }
    return 1;
}

} // namespace perf::single
