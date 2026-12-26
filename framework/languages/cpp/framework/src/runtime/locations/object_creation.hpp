/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/execution/task_result.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/execution_right.hpp"
#include "runtime/locations/location_repository.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <stop_token>
#include <utility>

namespace zlink::framework::runtime
{

// One object creation on this host, from its reservation until its object is open. When the host
// discards its objects, it ends the creation as well (Location runtime §5.1): the object is not
// recorded as Ready, its queue does not open, and the operation ends with Unavailable without
// waiting for the application. A default-constructed value belongs to a host without a lease.
class object_creation_t
{
  public:
    using clean_up_t =
      std::function<task_t<void> (authority_key_t, authority_snapshot_t, task_t<void>)>;

    object_creation_t () = default;
    object_creation_t (std::shared_ptr<execution_right_t> right,
                       std::uint64_t created_in,
                       std::stop_token stop,
                       clean_up_t clean_up) :
        _right (std::move (right)),
        _created_in (created_in),
        _stop (std::move (stop)),
        _clean_up (std::move (clean_up))
    {
    }

    bool discarded () const
    {
        return _right && _right->check (_created_in) == execution_right_t::admission_t::discarded;
    }

    // Requested after the host discarded the creation, to end a wait for the application.
    const std::stop_token &stop () const noexcept { return _stop; }

    // Gives the reservation back. A discarded creation leaves this to the cleanup of discarded
    // objects: the lease may be lost, and the Store may hold the Ready record already.
    task_t<void> release (std::shared_ptr<location_repository_t> store,
                          object_creation_key_t key,
                          object_reservation_fence_t fence) const
    {
        // The caller may end before the Store answers.
        const auto self = *this;
        if (self.discarded ())
            co_await self.clean_up (key, fence);
        else
            (void) co_await await_result (store->abort ({key, fence}));
    }

    task_t<void> clean_up (const object_creation_key_t &key,
                           const object_reservation_fence_t &fence) const
    {
        if (!_clean_up)
            return task_t<void> (result_t<void>::success ());
        authority_snapshot_t discarded;
        discarded.object_generation = fence.object_generation;
        discarded.authority_owner_generation = fence.authority_owner_generation;
        discarded.owner = fence.target.owner;
        discarded.allocation.object_kind = key.kind;
        discarded.allocation.target = fence.target;
        // The application may still run; nothing waits for it.
        return _clean_up (key.kind == placement_object_kind_t::actor
                            ? actor_authority_key (key.global_id)
                            : spot_authority_key (key.global_id),
                          std::move (discarded), task_t<void> (result_t<void>::success ()));
    }

  private:
    std::shared_ptr<execution_right_t> _right;
    std::uint64_t _created_in = 0;
    std::stop_token _stop;
    clean_up_t _clean_up;
};

} // namespace zlink::framework::runtime
