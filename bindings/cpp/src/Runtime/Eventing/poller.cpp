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
#include <unordered_map>
#include <utility>
#include <vector>

namespace zlink
{

struct poller_t::impl
{
    poller_item_registry_t registry;
    void *const poller = zlink_poller_new ();
    static constexpr unsigned closing = 1u << (sizeof (unsigned) * CHAR_BIT - 1);
    std::atomic<unsigned> calls{poller ? 0u : closing};

    // Pin before exposing the handle. A closed poller has the same result
    // as a null handle in Core, even if its address has since been reused.
    struct call_t
    {
        explicit call_t (impl &owner_) : owner (owner_)
        {
            auto state = owner.calls.load ();
            do {
                if (state & closing)
                    throw config_error_t (config_result_t::invalid_handle, EFAULT);
            } while (!owner.calls.compare_exchange_weak (state, state + 1));
        }
        call_t (const call_t &) = delete;
        ~call_t () { --owner.calls; }
        impl &owner;
    };

    bool valid () const noexcept { return !(calls.load () & closing); }

    ~impl ()
    {
        void *handle = poller;
        if (valid ())
            (void) zlink_poller_destroy (&handle);
    }

    void close ()
    {
        const unsigned active = calls.fetch_or (closing);
        if (active & closing)
            return;
        if (active) {
            // With exactly one pin, BUSY from size proves that the call
            // already entered Core's wait. Only then can destroy race it
            // safely and report Core's own close result. No new call can
            // enter between this observation and destroy.
            zlink_config_result_t error = ZLINK_CONFIG_OK;
            if (active == 1)
                (void) zlink_poller_size (poller, &error);
            if (error != ZLINK_CONFIG_BUSY) {
                calls.fetch_and (~closing);
                throw close_error_t (close_result_t::busy, EBUSY);
            }
        }
        void *handle = poller;
        const auto result = static_cast<close_result_t> (zlink_poller_destroy (&handle));
        if (result != close_result_t::ok) {
            calls.fetch_and (~closing);
            detail::throw_if_failed<close_error_t> (result);
        }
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

    // All generations retaining one registration share its release action.
    struct registration_t
    {
        std::shared_ptr<detail::completion_owner_t> owner;
        explicit registration_t (const std::shared_ptr<detail::completion_owner_t> &owner_) :
            owner (owner_)
        {
            owner->transfer_to_public (this);
        }
        ~registration_t () { owner->release_public (this); }
    };

    static std::shared_ptr<detail::completion_owner_t>
    claim (const std::shared_ptr<detail::completion_owner_t> &owner_)
    {
        if (!owner_)
            return {};
        return {std::make_shared<registration_t> (owner_), owner_.get ()};
    }

    void add (const std::shared_ptr<poller_item_t> &item_, zlink_config_result_t result_,
              const std::shared_ptr<detail::completion_owner_t> &completion_ = {})
    {
        detail::throw_if_failed<config_error_t> (static_cast<config_result_t> (result_));
        registry.update ([&] (poller_snapshot_t &next) {
            if (item_->source_kind == poll_source_kind_t::socket)
                next.sockets[item_->socket_handle] = item_.get ();
            next.entries.emplace (item_.get (), poller_registration_t{item_, completion_});
        });
    }

    void add_socket (void *socket_handle_, poll_event_flag_t events_, std::uintptr_t slot_,
                     bool native_poller_only_,
                     std::shared_ptr<detail::completion_owner_t> completion_owner_ = {})
    {
        call_t call (*this);
        auto item = std::make_shared<poller_item_t> ();
        item->socket_handle = socket_handle_;
        item->source_kind = poll_source_kind_t::socket;
        item->slot = slot_;
        item->completion_owner = std::move (completion_owner_);
        poller_item_registry_t::reader_t reader (registry);
        const auto *prior = reader.snapshot ? reader.snapshot->socket (socket_handle_) : nullptr;
        std::shared_ptr<detail::completion_owner_t> completion;
        if (native_poller_only_)
            completion = prior && prior->completion ? prior->completion : claim (item->completion_owner);
        add (item, zlink_poller_add (poller, socket_handle_, item.get (),
                                     static_cast<short> (events_)), completion);
    }

    void add_fd (int fd_, poll_event_flag_t events_, std::uintptr_t slot_)
    {
        call_t call (*this);
        auto item = std::make_shared<poller_item_t> ();
        item->fd = fd_;
        item->source_kind = poll_source_kind_t::fd;
        item->slot = slot_;
        add (item, zlink_poller_add_fd (poller, fd_, item.get (), static_cast<short> (events_)));
    }

    void add_timer (timer_t &timer_, std::uintptr_t slot_)
    {
        call_t call (*this);
        auto item = std::make_shared<poller_item_t> ();
        item->timer_handle = detail::native_handle (timer_);
        item->source_kind = poll_source_kind_t::timer;
        item->slot = slot_;
        add (item, zlink_poller_add_timer (poller, item->timer_handle, item.get ()));
    }

    void modify_socket (void *socket_handle_, poll_event_flag_t events_)
    {
        call_t call (*this);
        poller_item_registry_t::reader_t reader (registry);
        const auto *prior = reader.snapshot ? reader.snapshot->socket (socket_handle_) : nullptr;
        std::shared_ptr<detail::completion_owner_t> completion;
        if (prior && (static_cast<short> (events_) & ZLINK_POLLCOMPLETION))
            completion = prior->completion ? prior->completion : claim (prior->source->completion_owner);
        detail::throw_if_failed<config_error_t> (static_cast<config_result_t> (
          zlink_poller_modify (poller, socket_handle_, static_cast<short> (events_))));
        registry.update ([&] (poller_snapshot_t &next) {
            const auto it = next.sockets.find (socket_handle_);
            if (it != next.sockets.end ())
                next.entries.at (it->second).completion = completion;
        });
    }

    void modify_fd (int fd_, poll_event_flag_t events_)
    {
        call_t call (*this);
        detail::throw_if_failed<config_error_t> (static_cast<config_result_t> (
          zlink_poller_modify_fd (poller, fd_, static_cast<short> (events_))));
    }

    bool remove_socket (void *socket_handle_)
    {
        call_t call (*this);
        detail::throw_if_failed<config_error_t> (static_cast<config_result_t> (
          zlink_poller_remove (poller, socket_handle_)));
        registry.update ([&] (poller_snapshot_t &next) {
            const auto it = next.sockets.find (socket_handle_);
            if (it != next.sockets.end ()) {
                next.entries.erase (it->second);
                next.sockets.erase (it);
            }
        });
        return true;
    }

    bool remove_timer (timer_t &timer_)
    {
        call_t call (*this);
        void *handle = detail::native_handle (timer_);
        detail::throw_if_failed<config_error_t> (static_cast<config_result_t> (
          zlink_poller_remove_timer (poller, handle)));
        registry.update ([&] (poller_snapshot_t &next) {
            std::erase_if (next.entries, [handle] (const auto &item) {
                return item.second.source->source_kind == poll_source_kind_t::timer
                       && item.second.source->timer_handle == handle;
            });
        });
        return true;
    }

    bool remove_fd (int fd_)
    {
        call_t call (*this);
        detail::throw_if_failed<config_error_t> (static_cast<config_result_t> (
          zlink_poller_remove_fd (poller, fd_)));
        registry.update ([&] (poller_snapshot_t &next) {
            std::erase_if (next.entries, [fd_] (const auto &item) {
                return item.second.source->source_kind == poll_source_kind_t::fd
                       && item.second.source->fd == fd_;
            });
        });
        return true;
    }

    void settle_terminated_completion_owners (const poller_snapshot_t &snapshot_)
    {
        for (const auto &entry : snapshot_.entries) {
            const auto &item = entry.second;
            if (!item.completion)
                continue;
            const auto &owner = item.completion;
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
        auto &native_events = overlapping_events.empty () ? snapshot->native_events : overlapping_events;
        const size_t bounded_capacity = std::min (capacity_, static_cast<size_t> (INT_MAX));
        const int native_capacity = static_cast<int> (std::min (bounded_capacity, native_events.size ()));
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
            const auto found = snapshot->entries.find (native.user_data);
            if (found == snapshot->entries.end ())
                continue;
            const auto &item = *found->second.source;
            poll_event_t event;
            event.source_kind = item.source_kind;
            event.slot = item.slot;
            event.fd = item.source_kind == poll_source_kind_t::fd ? native.fd : 0;
            event.revents = static_cast<poll_event_flag_t> (native.events);
            const auto completion_owner =
              (native.events & static_cast<short> (poll_event_flag_t::pollcompletion))
                ? found->second.completion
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
    return _impl
      && _impl->valid ();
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
    _impl->add_socket (zlink::detail::native_handle (monitor_), events_, slot_, true);
}

void poller_t::add (socket_t &socket_, poll_event_flag_t events_, std::uintptr_t slot_)
{
    const bool native_only =
      (static_cast<short> (events_) & static_cast<short> (poll_event_flag_t::pollcompletion)) != 0;
    std::shared_ptr<detail::completion_owner_t> owner;
    const auto runtime = zlink::detail::runtime_state (socket_);
    if (runtime)
        owner = runtime->completion;
    _impl->add_socket (zlink::detail::native_handle (socket_), events_, slot_, native_only,
                       std::move (owner));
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
