/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/mesh/service_liveness_registry.hpp"

#include <algorithm>
#include <utility>
#include <vector>

namespace zlink::framework::detail::backend
{

// Binding resumes reply observers synchronously inside poller.wait. A rotation
// can visit several sockets, so retain each affected peer through the flush.
class received_activity_t
{
    using registry_t = runtime::mesh::service_liveness_registry_t;

  public:
    received_activity_t () noexcept : _previous (std::exchange (_current, this)) {}
    received_activity_t (const received_activity_t &) = delete;
    received_activity_t &operator= (const received_activity_t &) = delete;
    ~received_activity_t ()
    {
        _current = _previous;
        if (!_peers.empty ()) {
            const auto now = registry_t::clock_t::now ();
            for (const auto &peer : _peers)
                peer->record_received (now);
        }
    }

    static void record (const registry_t::connection_t &peer)
    {
        if (!_current) {
            peer->record_received (registry_t::clock_t::now ());
            return;
        }
        auto &peers = _current->_peers;
        if (std::find (peers.begin (), peers.end (), peer) == peers.end ())
            peers.push_back (peer);
    }

  private:
    inline static thread_local received_activity_t *_current = nullptr;
    received_activity_t *_previous;
    std::vector<registry_t::connection_t> _peers;
};

} // namespace zlink::framework::detail::backend
