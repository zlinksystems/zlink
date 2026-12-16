/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_CPP_RUNTIME_EVENTING_POLLER_SOCKET_CACHE_HPP_INCLUDED
#define ZLINK_CPP_RUNTIME_EVENTING_POLLER_SOCKET_CACHE_HPP_INCLUDED

#include <zlink/Contracts/Eventing/poll_event.hpp>

#include <zlink.h>

#include <cstdint>
#include <memory>
#include <unordered_map>
#include <vector>

namespace zlink
{

namespace detail
{
class completion_owner_t;
}

struct poller_item_t
{
    void *socket_handle = nullptr;
    int fd = 0;
    void *timer_handle = nullptr;
    poll_source_kind_t source_kind = poll_source_kind_t::socket;
    std::uintptr_t slot = 0;
    std::shared_ptr<detail::completion_owner_t> completion_owner;
};

struct poller_completion_t;

struct poller_registration_t
{
    std::shared_ptr<poller_item_t> source;
    std::shared_ptr<poller_completion_t> completion;
};

struct poller_snapshot_t
{
    std::unordered_map<const void *, poller_registration_t> entries;
    std::unordered_map<const void *, const void *> sockets;
    mutable std::vector<zlink_poller_event_t> native_events{1};
    poller_snapshot_t *retired_next = nullptr;

    poller_snapshot_t () = default;
    poller_snapshot_t (const poller_snapshot_t &other_) :
        entries (other_.entries), sockets (other_.sockets)
    {
    }

    const poller_registration_t *socket (const void *handle_) const
    {
        const auto found = sockets.find (handle_);
        return found == sockets.end () ? nullptr : &entries.at (found->second);
    }
};

} // namespace zlink

#endif
