/* SPDX-License-Identifier: MPL-2.0 */
#include "completion_owner.hpp"

#include "operation_state.hpp"
#include "operation_submit.hpp"
#include <Runtime/Native/message_access.hpp>

#include <zlink.h>

#include <cerrno>
#include <exception>

namespace zlink::detail
{
namespace
{

class completion_guard_t
{
  public:
    explicit completion_guard_t (zlink_completion_t &completion_) : _completion (completion_) {}
    ~completion_guard_t () { close (); }
    void close () noexcept
    {
        if (std::exchange (_open, false))
            zlink_completion_close (&_completion);
    }
    completion_guard_t (const completion_guard_t &) = delete;
    completion_guard_t &operator= (const completion_guard_t &) = delete;

  private:
    bool _open = true;
    zlink_completion_t &_completion;
};

int request_errno (request_result_t result_) noexcept
{
    switch (result_) {
        case request_result_t::timed_out:
            return ETIMEDOUT;
        case request_result_t::not_found:
            return ENOENT;
        case request_result_t::terminated:
            return ETERM;
        case request_result_t::protocol_error:
            return EPROTO;
        case request_result_t::rejected:
            return EACCES;
        case request_result_t::conflict:
            return EEXIST;
        case request_result_t::busy:
            return EBUSY;
        case request_result_t::not_connected:
            return ENOTCONN;
        case request_result_t::invalid_argument:
            return EINVAL;
        case request_result_t::invalid_state:
            return EFSM;
        case request_result_t::not_supported:
            return ENOTSUP;
        case request_result_t::backpressured:
            return EAGAIN;
        default:
            return EIO;
    }
}

submit_result_t send_terminal_result (int err_) noexcept
{
    if (err_ == ETERM || err_ == ESHUTDOWN)
        return submit_result_t::terminated;
    return submit_result_t::internal_error;
}

submit_error_t send_completion_error (zlink_send_complete_result_t result_,
                                      int terminal_errno_) noexcept
{
    switch (result_) {
        case ZLINK_SEND_NOT_FOUND:
            return submit_error_t (submit_result_t::not_found, terminal_errno_);
        case ZLINK_SEND_NOT_CONNECTED:
            return submit_error_t (submit_result_t::not_connected, terminal_errno_);
        default:
            return submit_error_t (submit_result_t::internal_error, EPROTO);
    }
}

bool is_lifecycle_errno (int err_) noexcept
{
    return err_ == ETERM || err_ == ESHUTDOWN;
}

} // namespace

completion_entry_t::completion_entry_t (async_operation_state_t<std::vector<message_t>> *reply_,
                                        async_operation_state_t<void> *admitted_,
                                        std::unique_ptr<operation_state_t> operation_) :
    _send (false), _reply (reply_), _admitted (admitted_), _operation (std::move (operation_))
{
}

completion_entry_t::completion_entry_t (async_operation_state_t<void> *admitted_,
                                        std::unique_ptr<operation_state_t> operation_,
                                        void *context_,
                                        uint64_t wait_token_) :
    _send (true),
    _context (context_),
    _reply (nullptr),
    _admitted (admitted_),
    _operation (std::move (operation_)),
    _completion_id (wait_token_)
{
}

completion_entry_t::~completion_entry_t ()
{
    if (_operation)
        restore_async_send_sources (*_operation);
    release_state (std::move (_operation));
}

void completion_entry_t::detach_send_sources () noexcept
{
    detach_async_send_sources (*_operation);
}

void completion_entry_t::publish (void *context_, uint64_t id_) noexcept
{
    _context = context_;
    _completion_id = id_;
}

bool completion_entry_t::start_request (void *context_)
{
    _context = context_;
    return submit_request_attempt (true);
}

bool completion_entry_t::submit_request_attempt (bool initial_)
{
    const bool admitted = submit_raw_request_state (*_operation, _context, &_completion_id, false);
    if (!admitted) {
        if (initial_)
            own_async_send_parts (*_operation);
        detach_send_sources ();
    } else {
        release_state (std::move (_operation));
        _admitted->complete ();
    }
    return admitted;
}

void completion_entry_t::finish () noexcept
{
    _attempt.store (terminal, std::memory_order_release);
    if (_result.exchange (complete) == sleeping)
        _result.notify_one ();
}

void completion_entry_t::fail (std::exception_ptr failure_) noexcept
{
    release_state (std::move (_operation));
    _failure = failure_;
    finish ();
    if (_admitted)
        _admitted->fail (failure_);
    if (_reply)
        _reply->fail (failure_);
}

void completion_entry_t::stop (int reason_) noexcept
{
    if (reason_ == dropped) {
        release_state (std::move (_operation));
        finish ();
    } else if (_operation) {
        fail (std::make_exception_ptr (submit_error_t (send_terminal_result (reason_), reason_)));
    } else {
        const auto result = is_lifecycle_errno (reason_) ? request_result_t::terminated
                                                         : request_result_t::internal_error;
        fail (std::make_exception_ptr (request_error_t (result, reason_)));
    }
}

void completion_entry_t::terminate (int error_) noexcept
{
    const int reason = error_ ? error_ : EIO;
    auto state = _attempt.load ();
    while (state == idle || state == active) {
        if (_attempt.compare_exchange_weak (state, reason)) {
            if (state == idle)
                stop (reason);
            return;
        }
    }
}

void completion_entry_t::abandon () noexcept
{
    terminate (dropped);
}

bool completion_entry_t::release_attempt () noexcept
{
    int state = active;
    if (_attempt.compare_exchange_strong (state, idle))
        return false;
    stop (state);
    return true;
}

completion_entry_t::capture_result_t
completion_entry_t::capture (zlink_completion_t &completion_) noexcept
{
    completion_guard_t guard (completion_);
    if (completion_.completion_id != _completion_id || completion_.user_context != _context
        || !_completion_id)
        return capture_result_t::pending;
    int state = idle;
    if (!_attempt.compare_exchange_strong (state, active))
        return capture_result_t::terminal;
    _completion_id = 0;
    if (_operation) {
        const auto kind = completion_.kind;
        const auto result = completion_.send_result;
        const auto error = completion_.send_terminal_errno;
        guard.close ();
        if (kind != ZLINK_COMPLETION_WRITABLE)
            fail (
              std::make_exception_ptr (submit_error_t (submit_result_t::internal_error, EPROTO)));
        else if (result != ZLINK_SEND_ADMITTED || error)
            fail (std::make_exception_ptr (send_completion_error (result, error)));
        else if (!release_attempt ())
            return capture_result_t::retry;
        return capture_result_t::terminal;
    }

    std::vector<message_t> parts;
    try {
        if (completion_.kind != ZLINK_COMPLETION_REQUEST)
            throw request_error_t (request_result_t::internal_error, EPROTO);
        if (completion_.request_result != ZLINK_REQUEST_OK) {
            const auto result = static_cast<request_result_t> (completion_.request_result);
            throw request_error_t (result, request_errno (result));
        }
        parts = adopt_native_parts (completion_.reply_parts, completion_.reply_part_count);
    }
    catch (...) {
        parts.clear ();
        guard.close ();
        fail (std::current_exception ());
        return capture_result_t::terminal;
    }
    guard.close ();
    if (!_reply)
        _reply_parts = std::move (parts);
    finish ();
    if (_reply)
        _reply->complete (std::move (parts));
    return capture_result_t::terminal;
}

bool completion_entry_t::retry () noexcept
{
    int state = idle;
    if (!_attempt.compare_exchange_strong (state, active))
        return true;
    try {
        if (!_send)
            submit_request_attempt (false);
        else if (submit_raw_send_state (*_operation, _context, &_completion_id, false)) {
            release_state (std::move (_operation));
            if (_attempt.exchange (terminal) != dropped)
                _admitted->complete ();
            finish ();
            return true;
        }
        return release_attempt ();
    }
    catch (...) {
        fail (std::current_exception ());
        return true;
    }
}

void completion_entry_t::wake_caller () noexcept
{
    auto state = sleeping;
    if (_result.compare_exchange_strong (state, pending))
        _result.notify_one ();
}

void completion_entry_t::wait_for_result () noexcept
{
    _result.wait (sleeping);
}

std::vector<message_t> completion_entry_t::take_request ()
{
    if (_failure)
        std::rethrow_exception (_failure);
    return std::move (_reply_parts);
}

// Bucket links are immutable for the socket lifetime. A published slot has
// one registry reference and one reference for each reader. Removing the
// registry reference prevents new readers. The last reader recycles storage.
struct completion_owner_t::slot_t
{
    static constexpr unsigned live = 1u << 31;
    std::atomic<unsigned> refs{};
    slot_t *next = nullptr;
    void *key = nullptr;
    std::shared_ptr<completion_entry_t> entry;
    enum phase_t
    {
        submitting,
        joining,
        published
    };
    std::atomic<phase_t> _phase{submitting};

    bool pin () noexcept
    {
        auto n = refs.load ();
        while (n & live)
            if (refs.compare_exchange_weak (n, n + 1))
                return true;
        return false;
    }

    void release () noexcept
    {
        if (refs.fetch_sub (1) == 2) {
            entry.reset ();
            refs.store (0, std::memory_order_release);
        }
    }

    void retire () noexcept
    {
        if (refs.fetch_and (~live) & live)
            release ();
    }

    void join () noexcept
    {
        auto phase = _phase.load (std::memory_order_acquire);
        if (phase == published)
            return;
        if (phase == submitting && !_phase.compare_exchange_strong (phase, joining)
            && phase == published)
            return;
        _phase.wait (joining);
    }
};

completion_owner_t::completion_owner_t (std::shared_ptr<socket_handle_t> socket_) :
    _socket (std::move (socket_))
{
}

completion_owner_t::~completion_owner_t ()
{
    shutdown ();
    for (auto &bucket : _buckets) {
        auto *slot = bucket.load ();
        while (slot) {
            auto *next = slot->next;
            delete slot;
            slot = next;
        }
    }
}

completion_owner_t::slot_t *completion_owner_t::reserve ()
{
    require_submit_open (!_shutdown.load ());
    auto id = _next.fetch_add (1);
    if (!id)
        id = _next.fetch_add (1);
    auto &bucket = _buckets[id % _buckets.size ()];
    auto *head = bucket.load ();
    slot_t *slot = head;
    for (; slot; slot = slot->next) {
        unsigned empty = 0;
        if (slot->refs.compare_exchange_strong (empty, 1))
            break;
    }
    if (!slot) {
        slot = new slot_t;
        slot->refs.store (1);
        do {
            slot->next = head;
        } while (!bucket.compare_exchange_weak (head, slot));
    }
    slot->key = reinterpret_cast<void *> (id);
    slot->_phase.store (slot_t::submitting, std::memory_order_relaxed);
    // One sentinel protects final cleanup, plus registry and publisher.
    slot->refs.store (slot_t::live | 3);
    if (_shutdown.load ()) {
        slot->retire ();
        slot->release ();
        require_submit_open (false);
    }
    return slot;
}

completion_owner_t::registration_t::registration_t (completion_owner_t &owner_) :
    _owner (owner_), _slot (owner_.reserve ())
{
}

completion_owner_t::registration_t::~registration_t ()
{
    if (_slot)
        publish ({});
}

void *completion_owner_t::registration_t::context () const noexcept
{
    return _slot->key;
}

void completion_owner_t::registration_t::publish (
  std::shared_ptr<completion_entry_t> entry_) noexcept
{
    auto *slot = std::exchange (_slot, nullptr);
    slot->entry = std::move (entry_);
    if (slot->_phase.exchange (slot_t::published) == slot_t::joining)
        slot->_phase.notify_all ();
    const int error = _owner._shutdown.load ();
    if (error && slot->entry)
        slot->entry->terminate (error);
    if (!slot->entry || error)
        slot->retire ();
    slot->release ();
}

void completion_owner_t::release_pin_t::operator() (slot_t *slot_) const noexcept
{
    slot_->release ();
}

completion_owner_t::pinned_slot_t completion_owner_t::find (void *context_) noexcept
{
    auto &bucket = _buckets[reinterpret_cast<uintptr_t> (context_) % _buckets.size ()];
    for (auto *slot = bucket.load (); slot; slot = slot->next) {
        if (!slot->pin ())
            continue;
        if (slot->key == context_) {
            slot->join ();
            if (slot->entry)
                return pinned_slot_t (slot);
        }
        slot->release ();
    }
    return {};
}

void completion_owner_t::require_public () const
{
    require_submit_open (!_shutdown.load ());
    if (!_public_owner.load ())
        throw submit_error_t (submit_result_t::invalid_state, EBUSY);
}

bool completion_owner_t::start_async_request (std::shared_ptr<completion_entry_t> entry_)
{
    require_public ();
    registration_t registration (*this);
    const bool admitted = entry_->start_request (registration.context ());
    registration.publish (std::move (entry_));
    return admitted;
}

void completion_owner_t::release_consumer () noexcept
{
    _draining.store (false);
    if (!_blocking.load () || _public_owner.load ())
        return;
    for (auto &bucket : _buckets) {
        for (auto *slot = bucket.load (); slot; slot = slot->next) {
            if (!slot->pin ())
                continue;
            if (slot->_phase.load () == slot_t::published && slot->entry)
                slot->entry->wake_caller ();
            slot->release ();
        }
    }
}

size_t completion_owner_t::drain ()
{
    if (_draining.exchange (true))
        return 0;
    try {
        const auto count = drain_impl (nullptr);
        release_consumer ();
        return count;
    }
    catch (...) {
        release_consumer ();
        throw;
    }
}

void completion_owner_t::drain_inline (const std::shared_ptr<completion_entry_t> &entry_)
{
    // Every blocking caller waits on its own result. While no public
    // poller is registered a wake may also let it progress that result.
    while (!entry_->settled ()) {
        if (!_public_owner.load () && !_draining.exchange (true)) {
            try {
                if (!_public_owner.load () && !entry_->settled ())
                    (void) drain_impl (entry_.get ());
            }
            catch (const binding_error_t &failure_) {
                shutdown (failure_.internal_errno ());
                release_consumer ();
                throw;
            }
            catch (...) {
                shutdown (EIO);
                release_consumer ();
                throw;
            }
            release_consumer ();
            continue;
        }

        ++_blocking;
        if (entry_->arm ()) {
            // Check again after publishing the waiter so a simultaneous
            // return to idle cannot leave this result without a consumer.
            if (_public_owner.load () || _draining.load ())
                entry_->wait_for_result ();
            else
                entry_->wake_caller ();
        }
        --_blocking;
    }
}

size_t completion_owner_t::drain_impl (completion_entry_t *inline_target_)
{
    size_t processed = 0;
    std::vector<pinned_slot_t> retries;
    bool blocking_receive = inline_target_ != nullptr;
    while (!_shutdown.load ()) {
        std::optional<socket_call_t> call;
        try {
            // A public drain can leave unread readiness to Core during
            // close. A consumed WRITABLE still belongs to this batch until
            // NO_DATA, including when Core rejects the concurrent close.
            call.emplace (*_socket, inline_target_ || !retries.empty ());
        }
        catch (const submit_error_t &) {
            break;
        }
        zlink_completion_t completion{};
        completion.struct_size = sizeof (completion);
        const zlink_recv_result_t rc = zlink_completion_recv (
          call->handle (), &completion,
          static_cast<zlink_recv_flags_t> (blocking_receive ? ZLINK_RECV_FLAGS_NONE
                                                            : ZLINK_RECV_FLAGS_DONTWAIT));
        const int receive_errno =
          rc == ZLINK_RECV_OK || rc == ZLINK_RECV_NO_DATA ? 0 : zlink_errno ();
        call.reset ();
        blocking_receive = false;
        if (rc == ZLINK_RECV_NO_DATA) {
            for (const auto &slot : retries) {
                if (_shutdown.load ())
                    return processed;
                if (slot->entry->retry ())
                    slot->retire ();
            }
            retries.clear ();
            if (inline_target_ && !inline_target_->settled () && !_public_owner.load ()) {
                blocking_receive = true;
                continue;
            }
            break;
        }
        if (rc != ZLINK_RECV_OK) {
            for (const auto &slot : retries) {
                slot->entry->terminate (receive_errno);
                slot->retire ();
            }
            throw recv_error_t (static_cast<recv_result_t> (rc), receive_errno);
        }

        if (auto slot = find (completion.user_context)) {
            const auto result = slot->entry->capture (completion);
            if (result == completion_entry_t::capture_result_t::terminal)
                slot->retire ();
            else if (result == completion_entry_t::capture_result_t::retry)
                retries.push_back (std::move (slot));
        } else {
            zlink_completion_close (&completion);
        }
        ++processed;
    }
    return processed;
}

void completion_owner_t::transfer_to_public (const void *poller_owner_)
{
    if (_shutdown.load ())
        throw config_error_t (config_result_t::invalid_state, ESHUTDOWN);
    const void *expected = nullptr;
    if (!_public_owner.compare_exchange_strong (expected, poller_owner_)
        && expected != poller_owner_)
        throw config_error_t (config_result_t::invalid_state, EBUSY);
}

void completion_owner_t::release_public (const void *poller_owner_) noexcept
{
    if (_public_owner.compare_exchange_strong (poller_owner_, nullptr)
        && !_draining.exchange (true))
        release_consumer ();
}

void completion_owner_t::shutdown (int terminal_errno_) noexcept
{
    int expected = 0;
    if (!_shutdown.compare_exchange_strong (expected, terminal_errno_ ? terminal_errno_ : EIO))
        return;
    for (auto &bucket : _buckets) {
        for (auto *slot = bucket.load (); slot; slot = slot->next) {
            if (!slot->pin ())
                continue;
            // A submit still in Core publishes its own result and observes
            // shutdown directly. Close never waits for it or the consumer.
            if (slot->_phase.load () == slot_t::published && slot->entry)
                slot->entry->terminate (_shutdown.load ());
            slot->retire ();
            slot->release ();
        }
    }
}

} // namespace zlink::detail
