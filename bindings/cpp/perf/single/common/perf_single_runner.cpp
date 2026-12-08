#include "perf_single_common.hpp"

#include <charconv>
#include <iostream>
#include <limits>
#include <string_view>

namespace perf::single
{

int run_standard_bench_main (int argc, char **argv, const char *pattern, run_fn_t run)
{
    if (argc == 2 && std::string_view (argv[1]) == "--warmup-ms") {
        std::cout << SINGLE_WARMUP_MS.count () << '\n';
        return 0;
    }
    if (argc != 4) {
        std::cerr << "usage: <lib_name> <transport> <size>\n";
        return 1;
    }

    const std::string lib = argv[1];
    const std::string transport = argv[2];
    const std::string_view size_arg = argv[3];
    size_t size = 0;
    const auto end = size_arg.data () + size_arg.size ();
    const auto parsed = std::from_chars (size_arg.data (), end, size);
    if (parsed.ec != std::errc () || parsed.ptr != end || size < perf_single_metric::header_size ()
        || size > std::numeric_limits<uint32_t>::max ()) {
        std::cerr << "invalid payload size for the metric header\n";
        return 1;
    }

    try {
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
