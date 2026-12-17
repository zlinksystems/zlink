/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink/Contracts/Eventing/poller.hpp"

#include <Runtime/Core/duration_conversion.hpp>
#include <Runtime/Eventing/monitor_access.hpp>
#include <Runtime/Eventing/poller_item_registry.hpp>
#include <Runtime/Eventing/poller_socket_cache.hpp>
#include <Runtime/Eventing/timer_access.hpp>
#include <Runtime/Sockets/socket_access.hpp>
#include <Runtime/Sockets/socket_runtime_state.hpp>

#include <zlink.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <climits>
#include <thread>
#include <utility>
#include <vector>

namespace zlink
{

// A snapshot retains the address used for ownership comparisons, but
// removal releases the public drain role independently of snapshot lifetime.
struct poller_completion_t
{
    explicit poller_completion_t (std::shared_ptr<detail::completion_owner_t> owner_) :
        owner (std::move (owner_))
    {
        owner->transfer_to_public (this);
    }
    ~poller_completion_t () { release (); }
    void release () const noexcept { owner->release_public (this); }
    const std::shared_ptr<detail::completion_owner_t> owner;
};

struct poller_t::impl
{
    poller_item_registry_t registry;
    void *const poller = zlink_poller_new ();
    static constexpr unsigned closing = 1u << (sizeof (unsigned) * CHAR_BIT - 1);
    static constexpr unsigned closed = closing >> 1;
    static constexpr unsigned probing = closed >> 1;
    std::atomic<unsigned> calls{poller ? 0u : closed};

    // Each overlapping close keeps its own result until it returns. A later
    // destroy attempt cannot overwrite an earlier Busy result.
    struct close_request_t
    {
        close_request_t *next;
        close_result_t result = close_result_t::ok;
        int error = 0;
        std::atomic<bool> done{};
    };
    std::atomic<close_request_t *> closers{};

    static void yield_for_close ()
    {
        // Only the close path and callers awaiting its native result yield.
        std::this_thread::yield ();
    }

    unsigned settled_state () const noexcept
    {
        auto state = calls.load ();
        while (state & closing) {
            yield_for_close ();
            state = calls.load ();
        }
        return state;
    }

    // Pin before exposing the handle. A closed poller has the same result
    // as a null handle in Core, even if its address has since been reused.
    struct call_t
    {
        explicit call_t (impl &owner_) : owner (owner_)
        {
            unsigned state;
            do {
                state = owner.settled_state ();
                if (state & closed)
                    throw config_error_t (config_result_t::invalid_handle, EFAULT);
                // A new caller invalidates a size probe even if the previous
                // sole caller retires and the count returns to one.
            } while (!owner.calls.compare_exchange_weak (state, (state & ~probing) + 1));
        }
        call_t (const call_t &) = delete;
        ~call_t () { --owner.calls; }
        impl &owner;
    };

    bool valid () const noexcept { return !(settled_state () & closed); }

    ~impl ()
    {
        void *handle = poller;
        if (valid ()) {
            (void) zlink_poller_destroy (&handle);
            release_all ();
        }
    }

    void destroy (close_request_t &request)
    {
        for (;;) {
            auto state = calls.load ();
            if (state & closed)
                return;
            const auto active = state & ~probing;
            if (active > 1) {
                yield_for_close ();
                continue;
            }
            if (active == 1) {
                if (!(state & probing) && !calls.compare_exchange_strong (state, probing | 1))
                    continue;
                state = probing | 1;
                zlink_config_result_t error = ZLINK_CONFIG_OK;
                (void) zlink_poller_size (poller, &error);
                if (error != ZLINK_CONFIG_BUSY) {
                    yield_for_close ();
                    continue;
                }
            }
            // Only an idle handle or the very same active wait may proceed.
            if (calls.compare_exchange_strong (state, closing | active))
                break;
        }
        void *handle = poller;
        request.result = static_cast<close_result_t> (zlink_poller_destroy (&handle));
        if (request.result != close_result_t::ok) {
            request.error = detail::current_errno ();
            calls.fetch_and (~closing);
            return;
        }
        // The wait may still be returning from Core and dropping its pin.
        calls.fetch_xor (closing | closed);
        release_all ();
    }

    void close ()
    {
        close_request_t request;
        request.next = closers.load ();
        while (!closers.compare_exchange_weak (request.next, &request)) {
        }
        if (!request.next) {
            destroy (request);
            auto *peer = closers.exchange (nullptr);
            while (peer != &request) {
                auto *next = peer->next;
                peer->result = request.result;
                peer->error = request.error;
                // The peer can leave its stack frame as soon as it sees done.
                peer->done = true;
                peer = next;
            }
        } else {
            while (!request.done.load ())
                yield_for_close ();
        }
        detail::throw_if_failed<close_error_t> (request.result, request.error);
    }

    void release_all () noexcept
    {
        poller_item_registry_t::reader_t reader (registry);
        for (const auto &[key, entry] : reader.snapshot->entries)
            if (entry.completion)
                entry.completion->release ();
        registry.close ();
    }

    int size ()
    {
        call_t call (*this);
        zlink_config_result_t error = ZLINK_CONFIG_OK;
        const int result = zlink_poller_size (poller, &error);
        if (result < 0)
            throw config_error_t (static_cast<config_result_t> (error), detail::current_errno ());
        return result;
    }

    static std::shared_ptr<poller_completion_t> claim (const poller_item_t &item_,
                                                       const poller_registration_t *prior_)
    {
        if (!item_.completion_owner)
            return {};
        if (prior_ && prior_->completion)
            return prior_->completion;
        return std::make_shared<poller_completion_t> (item_.completion_owner);
    }

    // Publish user_data before Core can return it. A failed registration
    // removes only its own entry, preserving an existing socket index.
    template <typename Add>
    void
    add (const std::shared_ptr<poller_item_t> &item_, Add native_add_, bool completion_ = false)
    {
        poller_registration_t entry{item_, {}};
        if (completion_) {
            poller_item_registry_t::reader_t reader (registry);
            entry.completion = claim (*item_, reader.snapshot->socket (item_->socket_handle));
        }
        // A failed CAS repeats only publication, never ownership transfer.
        bool replacing = false;
        registry.update ([&] (poller_snapshot_t &next) {
            if (item_->source_kind == poll_source_kind_t::socket)
                replacing = !next.sockets.emplace (item_->socket_handle, item_.get ()).second;
            next.entries.emplace (item_.get (), entry);
        });
        const auto result = native_add_ ();
        if (result != ZLINK_CONFIG_OK) {
            const int error = detail::current_errno ();
            erase (item_.get ());
            throw config_error_t (static_cast<config_result_t> (result), error);
        }
        if (replacing) {
            registry.update ([&] (poller_snapshot_t &next) {
                if (next.entries.contains (item_.get ()))
                    next.sockets[item_->socket_handle] = item_.get ();
            });
        }
    }

    void erase (const poller_item_t *item_)
    {
        std::shared_ptr<poller_completion_t> removed;
        registry.update ([&] (poller_snapshot_t &next) {
            removed.reset ();
            const auto entry = next.entries.find (item_);
            if (entry == next.entries.end ())
                return;
            removed = entry->second.completion;
            next.entries.erase (entry);
            const auto it = next.sockets.find (item_->socket_handle);
            if (it != next.sockets.end () && it->second == item_)
                next.sockets.erase (it);
            if (removed
                && std::any_of (
                  next.entries.begin (), next.entries.end (),
                  [&] (const auto &other) { return other.second.completion == removed; }))
                removed.reset ();
        });
        if (removed)
            removed->release ();
    }

    void add_socket (void *socket_handle_,
                     poll_event_flag_t events_,
                     std::uintptr_t slot_,
                     std::shared_ptr<detail::completion_owner_t> completion_owner_ = {})
    {
        call_t call (*this);
        auto item = std::make_shared<poller_item_t> ();
        item->socket_handle = socket_handle_;
        item->source_kind = poll_source_kind_t::socket;
        item->slot = slot_;
        item->completion_owner = std::move (completion_owner_);
        add (
          item,
          [&] {
              return zlink_poller_add (poller, socket_handle_, item.get (),
                                       static_cast<short> (events_));
          },
          (static_cast<short> (events_) & ZLINK_POLLCOMPLETION) != 0);
    }

    void add_fd (int fd_, poll_event_flag_t events_, std::uintptr_t slot_)
    {
        call_t call (*this);
        auto item = std::make_shared<poller_item_t> ();
        item->fd = fd_;
        item->source_kind = poll_source_kind_t::fd;
        item->slot = slot_;
        add (item, [&] {
            return zlink_poller_add_fd (poller, fd_, item.get (), static_cast<short> (events_));
        });
    }

    void add_timer (timer_t &timer_, std::uintptr_t slot_)
    {
        call_t call (*this);
        auto item = std::make_shared<poller_item_t> ();
        item->timer_handle = detail::native_handle (timer_);
        item->source_kind = poll_source_kind_t::timer;
        item->slot = slot_;
        add (item,
             [&] { return zlink_poller_add_timer (poller, item->timer_handle, item.get ()); });
    }

    void modify_socket (void *socket_handle_, poll_event_flag_t events_)
    {
        call_t call (*this);
        poller_item_registry_t::reader_t reader (registry);
        const auto *prior = reader.snapshot->socket (socket_handle_);
        std::shared_ptr<poller_completion_t> completion;
        if (prior && (static_cast<short> (events_) & ZLINK_POLLCOMPLETION))
            completion = claim (*prior->source, prior);
        detail::throw_if_failed<config_error_t> (static_cast<config_result_t> (
          zlink_poller_modify (poller, socket_handle_, static_cast<short> (events_))));
        std::shared_ptr<poller_completion_t> removed;
        registry.update ([&] (poller_snapshot_t &next) {
            removed.reset ();
            const auto *current = next.socket (socket_handle_);
            if (prior && current && current->source == prior->source)
                removed =
                  std::exchange (next.entries.at (prior->source.get ()).completion, completion);
        });
        if (removed && removed != completion)
            removed->release ();
    }

    void modify_fd (int fd_, poll_event_flag_t events_)
    {
        call_t call (*this);
        detail::throw_if_failed<config_error_t> (static_cast<config_result_t> (
          zlink_poller_modify_fd (poller, fd_, static_cast<short> (events_))));
    }

    template <typename Matches, typename Remove>
    bool remove (Matches matches_, Remove native_remove_)
    {
        call_t call (*this);
        poller_item_registry_t::reader_t reader (registry);
        const auto &entries = reader.snapshot->entries;
        const auto prior = std::find_if (entries.begin (), entries.end (), [&] (const auto &entry) {
            return matches_ (*entry.second.source);
        });
        detail::throw_if_failed<config_error_t> (static_cast<config_result_t> (native_remove_ ()));
        if (prior != entries.end ())
            erase (prior->second.source.get ());
        return true;
    }

    bool remove_socket (void *socket_handle_)
    {
        call_t call (*this);
        poller_item_registry_t::reader_t reader (registry);
        const auto *prior = reader.snapshot->socket (socket_handle_);
        detail::throw_if_failed<config_error_t> (
          static_cast<config_result_t> (zlink_poller_remove (poller, socket_handle_)));
        if (prior)
            erase (prior->source.get ());
        return true;
    }

    bool remove_timer (timer_t &timer_)
    {
        void *handle = detail::native_handle (timer_);
        return remove (
          [&] (const poller_item_t &item) {
              return item.source_kind == poll_source_kind_t::timer && item.timer_handle == handle;
          },
          [&] { return zlink_poller_remove_timer (poller, handle); });
    }

    bool remove_fd (int fd_)
    {
        return remove (
          [&] (const poller_item_t &item) {
              return item.source_kind == poll_source_kind_t::fd && item.fd == fd_;
          },
          [&] { return zlink_poller_remove_fd (poller, fd_); });
    }

    void settle_terminated_completion_owners (const poller_snapshot_t &snapshot_)
    {
        for (const auto &entry : snapshot_.entries) {
            const auto &item = entry.second;
            if (!item.completion)
                continue;
            const auto &owner = item.completion->owner;
            try {
                (void) owner->drain ();
            }
            catch (const binding_error_t &failure_) {
                const int failure_errno = failure_.internal_errno ();
                owner->shutdown (failure_errno != 0 ? failure_errno : EIO);
            }
            catch (...) {
                owner->shutdown (EIO);
            }
        }
    }

    size_t wait (poll_event_t *events_, size_t capacity_, long timeout_)
    {
        poller_item_registry_t::reader_t reader (registry);
        const auto *snapshot = reader.snapshot;
        std::vector<zlink_poller_event_t> overlapping_events;
        if (!reader.first || !snapshot)
            overlapping_events.resize (snapshot ? snapshot->native_events.size () : 1);
        auto &native_events =
          overlapping_events.empty () ? snapshot->native_events : overlapping_events;
        const size_t bounded_capacity = std::min (capacity_, static_cast<size_t> (INT_MAX));
        const int native_capacity =
          static_cast<int> (std::min (bounded_capacity, native_events.size ()));
        zlink_config_result_t error = ZLINK_CONFIG_OK;
        int rc;
        {
            call_t call (*this);
            rc = zlink_poller_wait (poller, events_ ? native_events.data () : nullptr,
                                    native_capacity, timeout_, &error);
        }
        if (rc <= 0) {
            if (rc == 0)
                return 0;
            const int err = detail::current_errno ();
            if (snapshot && (err == ETERM || err == ESHUTDOWN))
                settle_terminated_completion_owners (*snapshot);
            throw config_error_t (static_cast<config_result_t> (error), err);
        }

        size_t out = 0;
        for (int i = 0; i < rc; ++i) {
            const zlink_poller_event_t &native = native_events[static_cast<size_t> (i)];
            const auto *source = reader.find (native.user_data);
            if (!source)
                continue;
            const auto &item = *source;
            poll_event_t event;
            event.source_kind = item.source_kind;
            event.slot = item.slot;
            event.fd = item.source_kind == poll_source_kind_t::fd ? native.fd : 0;
            event.revents = static_cast<poll_event_flag_t> (native.events);
            const auto completion_owner =
              (native.events & static_cast<short> (poll_event_flag_t::pollcompletion))
                ? item.completion_owner
                : std::shared_ptr<detail::completion_owner_t>{};
            if (completion_owner) {
                size_t processed = 0;
                try {
                    processed = completion_owner->drain ();
                }
                catch (const binding_error_t &failure_) {
                    const int failure_errno = failure_.internal_errno ();
                    completion_owner->shutdown (failure_errno != 0 ? failure_errno : EIO);
                    throw;
                }
                catch (...) {
                    completion_owner->shutdown (EIO);
                    throw;
                }
                if (processed == 0)
                    event.revents = static_cast<poll_event_flag_t> (
                      static_cast<short> (event.revents)
                      & ~static_cast<short> (poll_event_flag_t::pollcompletion));
            }
            if (event.revents == poll_event_flag_t::none)
                continue;
            events_[out++] = event;
        }
        return out;
    }
};

poller_t::poller_t () : _impl (std::make_unique<impl> ())
{
}

poller_t::~poller_t () = default;

poller_t::poller_t (poller_t &&other_) noexcept = default;

poller_t &poller_t::operator= (poller_t &&other_) noexcept = default;

bool poller_t::valid () const noexcept
{
    return _impl && _impl->valid ();
}

int poller_t::size () const
{
    if (!_impl)
        throw config_error_t (config_result_t::invalid_handle, EINVAL);
    return _impl->size ();
}

void poller_t::add_fd (int fd_, poll_event_flag_t events_, std::uintptr_t slot_)
{
    _impl->add_fd (fd_, events_, slot_);
}

void poller_t::add (timer_t &timer_, std::uintptr_t slot_)
{
    _impl->add_timer (timer_, slot_);
}

void poller_t::add (socket_monitor_t &monitor_, poll_event_flag_t events_, std::uintptr_t slot_)
{
    _impl->add_socket (zlink::detail::native_handle (monitor_), events_, slot_);
}

void poller_t::add (socket_t &socket_, poll_event_flag_t events_, std::uintptr_t slot_)
{
    std::shared_ptr<detail::completion_owner_t> owner;
    const auto runtime = zlink::detail::runtime_state (socket_);
    if (runtime)
        owner = runtime->completion;
    _impl->add_socket (zlink::detail::native_handle (socket_), events_, slot_, std::move (owner));
}

void poller_t::modify_fd (int fd_, poll_event_flag_t events_)
{
    _impl->modify_fd (fd_, events_);
}

void poller_t::modify (socket_monitor_t &monitor_, poll_event_flag_t events_)
{
    _impl->modify_socket (zlink::detail::native_handle (monitor_), events_);
}

void poller_t::modify (socket_t &socket_, poll_event_flag_t events_)
{
    _impl->modify_socket (zlink::detail::native_handle (socket_), events_);
}

bool poller_t::remove (timer_t &timer_)
{
    return _impl->remove_timer (timer_);
}

bool poller_t::remove (socket_monitor_t &monitor_)
{
    return _impl->remove_socket (zlink::detail::native_handle (monitor_));
}

bool poller_t::remove (socket_t &socket_)
{
    return _impl->remove_socket (zlink::detail::native_handle (socket_));
}

bool poller_t::remove_fd (int fd_)
{
    return _impl->remove_fd (fd_);
}

size_t poller_t::wait (poll_event_t *events_, size_t capacity_, std::chrono::milliseconds timeout_)
{
    return _impl->wait (events_, capacity_, detail::native_poll_timeout_ms (timeout_));
}

int poll (poll_item_t *items_, size_t count_, std::chrono::milliseconds timeout_)
{
    std::vector<zlink_pollitem_t> native_items (count_);
    for (size_t i = 0; i < count_; ++i) {
        if (items_[i].socket)
            native_items[i].socket = detail::native_handle (*items_[i].socket);
        native_items[i].fd = static_cast<zlink_fd_t> (items_[i].fd);
        native_items[i].events = static_cast<short> (items_[i].events);
    }

    zlink_config_result_t error = static_cast<zlink_config_result_t> (0);
    const int rc = zlink_poll (native_items.empty () ? nullptr : native_items.data (),
                               static_cast<int> (native_items.size ()),
                               detail::native_poll_timeout_ms (timeout_), &error);
    if (rc < 0) {
        if (error != 0)
            throw config_error_t (static_cast<config_result_t> (error), detail::current_errno ());
        throw config_error_t (config_result_t::internal_error, detail::current_errno ());
    }

    for (size_t i = 0; i < count_; ++i)
        items_[i].revents = static_cast<poll_event_flag_t> (native_items[i].revents);
    return rc;
}

void poller_t::close ()
{
    if (!_impl)
        return;
    _impl->close ();
}

} // namespace zlink
