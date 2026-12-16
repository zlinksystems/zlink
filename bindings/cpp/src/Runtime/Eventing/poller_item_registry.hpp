/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_CPP_RUNTIME_EVENTING_POLLER_ITEM_REGISTRY_HPP_INCLUDED
#define ZLINK_CPP_RUNTIME_EVENTING_POLLER_ITEM_REGISTRY_HPP_INCLUDED

#include <Runtime/Eventing/poller_socket_cache.hpp>

#include <algorithm>
#include <atomic>

namespace zlink
{

// Readers pin the current generation before loading its address. A writer
// replaces it once, then puts the old generation on the reclamation list.
// No reader can observe a recycled address during a compare/exchange.
class poller_item_registry_t
{
  public:
    class reader_t
    {
      public:
        explicit reader_t (poller_item_registry_t &registry_) :
            registry (registry_),
            first (registry._readers.fetch_add (1) == 0),
            snapshot (registry._current.load ())
        {
        }

        ~reader_t ()
        {
            if (registry._readers.fetch_sub (1) == 1)
                registry.collect ();
        }
        // Core can accept a new source between the first snapshot and
        // native wait. The same reader pins both generations through conversion.
        const poller_item_t *find (const void *key_) const noexcept
        {
            if (snapshot) {
                const auto it = snapshot->entries.find (key_);
                if (it != snapshot->entries.end ())
                    return it->second.source.get ();
            }
            const auto *latest = registry._current.load ();
            if (!latest || latest == snapshot)
                return nullptr;
            const auto it = latest->entries.find (key_);
            return it == latest->entries.end () ? nullptr : it->second.source.get ();
        }

        reader_t (const reader_t &) = delete;
        poller_item_registry_t &registry;
        const bool first;
        const poller_snapshot_t *const snapshot;
    };

    ~poller_item_registry_t () { close (); }

    template <typename Change> void update (Change change_)
    {
        reader_t reader (*this);
        auto *current = _current.load ();
        while (current) {
            auto next = std::make_unique<poller_snapshot_t> (*current);
            change_ (*next);
            next->native_events.resize (std::max<size_t> (1, next->entries.size ()));
            if (_current.compare_exchange_strong (current, next.get ())) {
                next.release ();
                retire (current, current);
                return;
            }
        }
    }

    void close () noexcept
    {
        if (auto *last = _current.exchange (nullptr)) {
            retire (last, last);
            collect ();
        }
    }

  private:
    void retire (poller_snapshot_t *head_, poller_snapshot_t *tail_) noexcept
    {
        tail_->retired_next = _retired.load ();
        while (!_retired.compare_exchange_weak (tail_->retired_next, head_)) {
        }
    }

    void collect () noexcept
    {
        while (!_readers.load ()) {
            auto *list = _retired.exchange (nullptr);
            if (!list)
                return;
            // A new reader and writer could have entered before the exchange.
            // Return that batch to the last reader if it is still in use.
            if (_readers.load ()) {
                auto *tail = list;
                while (tail->retired_next)
                    tail = tail->retired_next;
                retire (list, tail);
                continue;
            }
            while (list) {
                auto *next = list->retired_next;
                delete list;
                list = next;
            }
        }
    }

    std::atomic<unsigned> _readers{};
    std::atomic<poller_snapshot_t *> _current{new poller_snapshot_t};
    std::atomic<poller_snapshot_t *> _retired{};
};

} // namespace zlink

#endif
