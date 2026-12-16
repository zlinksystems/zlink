#ifndef PERF_MULTI_CLIENT_HELPERS_HPP
#define PERF_MULTI_CLIENT_HELPERS_HPP

#include "perf_common.hpp"
#include "perf_multi_measurement.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <string>
#include <vector>

namespace perf
{
namespace multi
{

// Echo clients keep their sockets open until every admitted record has been
// received. This counts teardown work only; it never gates active sends.
class echo_reply_drain_t
{
  public:
    explicit echo_reply_drain_t (size_t sockets = 0) : _pending (sockets) {}

    // Admission can precede delivery of the sender continuation.
    void submitted (size_t slot) { ++_pending[slot]; }

    bool finished (size_t slot)
    {
        if (_pending[slot] == 0) {
            errno = EPROTO;
            return false;
        }
        --_pending[slot];
        return true;
    }

    bool empty () const
    {
        return std::all_of (_pending.begin (), _pending.end (), [] (size_t n) { return n == 0; });
    }

    void begin_dispatch () { _receive_burst.reset (); }

    template <typename TSubmit>
    void service_paced_reply (const perf_multi_measurement::schedule_t *schedule,
                              int receive_result,
                              TSubmit submit_due)
    {
        if (schedule && receive_result >= 0 && _receive_burst.complete ())
            submit_due ();
    }

  private:
    std::vector<size_t> _pending;
    perf_multi_measurement::message_burst_t _receive_burst;
};

inline std::string parse_endpoint_arg (int argc, char **argv)
{
    for (int i = 3; i + 1 < argc; ++i) {
        if (std::strcmp (argv[i], "--endpoint") == 0)
            return argv[i + 1];
    }
    return std::string ();
}

} // namespace multi
} // namespace perf

#endif
