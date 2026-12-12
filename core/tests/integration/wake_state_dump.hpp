/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_WAKE_STATE_DUMP_HPP_INCLUDED
#define ZLINK_WAKE_STATE_DUMP_HPP_INCLUDED

#include <zlink.h>

#include <cstddef>
#include <cstdint>
#include <vector>

namespace wake_probe
{
struct receive_t
{
    uint64_t enter_ns = 0;
    uint64_t return_ns = 0;
    uint32_t client = UINT32_MAX;
    uint32_t sequence = UINT32_MAX;
    int rc = 0;
    int error = 0;
};

class scope_t
{
  public:
    scope_t ();
    ~scope_t ();
    bool enabled;
    bool observe;
    bool force;
};

// A synchronous first sample keeps the failure boundary ahead of any further
// recv. The follow-up sampler never calls recv or dereferences a pipe/engine.
void dump (const char *stage_, void *server_, const std::vector<void *> &clients_,
           const std::vector<size_t> &accepted_, const std::vector<size_t> &drained_,
           const std::vector<zlink_completion_id_t> &tokens_, bool retried_,
           const receive_t &last_, const receive_t &failure_, bool observe_,
           std::vector<unsigned char> &payload_, int recv_timeout_ms_);
}

#endif
