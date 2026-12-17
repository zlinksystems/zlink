/* SPDX-License-Identifier: MPL-2.0 */
#include "completion_owner.hpp"

#include "operation_state.hpp"
#include "operation_submit.hpp"
#include <Runtime/Native/message_access.hpp>

#include <zlink.h>

#include <bit>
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
    _attempt.store (terminal);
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
        parts.resize (completion_.reply_part_count);
        for (size_t i = 0; i < parts.size (); ++i)
            adopt_native_message (parts[i], &completion_.reply_parts[i]);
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

// A slot never leaves its segment. A published slot has one registry
// reference and one reference for each reader. Removing the registry reference
// prevents new readers. The last reader returns the slot's free bit to its
// segment bitmap.
struct completion_owner_t::slot_t
{
    static constexpr unsigned live = 1u << 31;
    std::atomic<unsigned> refs{};
    enum phase_t
    {
        submitting,
        joining,
        published
    };
    std::atomic<phase_t> _phase{submitting};
    uint32_t offset = 0;
    uint8_t segment = 0;
    uintptr_t generation = 0;
    void *key = nullptr;
    std::shared_ptr<completion_entry_t> entry;

    bool pin () noexcept
    {
        auto n = refs.load ();
        while (n & live)
            if (refs.compare_exchange_weak (n, n + 1))
                return true;
        return false;
    }

    // True when this call dropped the last reference: the caller frees it.
    bool unpin () noexcept
    {
        if (refs.fetch_sub (1) != 2)
            return false;
        entry.reset ();
        refs.store (0);
        return true;
    }

    void join () noexcept
    {
        auto phase = submitting;
        if (_phase.compare_exchange_strong (phase, joining))
            _phase.wait (joining);
    }
};

struct completion_owner_t::segment_t
{
    static constexpr unsigned max_levels = 4;

    explicit segment_t (unsigned index_) :
        index (index_), slots (std::make_unique<slot_t[]> (key_codec_t::first_segment << index_))
    {
        const uint32_t size = key_codec_t::first_segment << index_;
        for (uint32_t i = 0; i < size; ++i) {
            slots[i].segment = static_cast<uint8_t> (index_);
            slots[i].offset = i;
        }
        std::array<uint32_t, max_levels> counts{};
        uint32_t words = uint32_t{1} << index_;
        uint32_t total = 0;
        depth = 0;
        while (true) {
            counts[depth] = words;
            total += words;
            ++depth;
            if (words == 1)
                break;
            words = (words + 63) >> 6;
        }
        bitmap = std::make_unique<std::atomic<uint64_t>[]> (total);
        uint32_t cursor = 0;
        for (unsigned lv = 0; lv < depth; ++lv) {
            levels[lv] = bitmap.get () + cursor;
            const uint32_t count = counts[lv];
            if (lv == 0) {
                for (uint32_t w = 0; w < count; ++w)
                    levels[lv][w].store (~uint64_t{0}, std::memory_order_relaxed);
            } else {
                const uint32_t children = counts[lv - 1];
                for (uint32_t w = 0; w < count; ++w) {
                    const uint32_t rem = children - (w << 6);
                    const uint64_t mask = rem >= 64 ? ~uint64_t{0} : (uint64_t{1} << rem) - 1;
                    levels[lv][w].store (mask, std::memory_order_relaxed);
                }
            }
            cursor += count;
        }
    }

    unsigned index = 0;
    unsigned depth = 0;
    std::unique_ptr<slot_t[]> slots;
    std::unique_ptr<std::atomic<uint64_t>[]> bitmap;
    std::array<std::atomic<uint64_t> *, max_levels> levels{};
};

completion_owner_t::completion_owner_t (std::shared_ptr<socket_handle_t> socket_,
                                        unsigned max_segments_) :
    _socket (std::move (socket_)),
    _segment_count (max_segments_ == 0
                      ? 1
                      : (max_segments_ < key_codec_t::segment_count ? max_segments_
                                                                    : key_codec_t::segment_count)),
    _slot_limit (key_codec_t::slot_limit (_segment_count))
{
}

completion_owner_t::~completion_owner_t ()
{
    shutdown ();
    for (auto &segment : _segments)
        delete segment.load ();
}

void completion_owner_t::propagate_up (segment_t &seg_,
                                       unsigned from_level_,
                                       uint32_t child_word_) noexcept
{
    uint32_t idx = child_word_;
    for (unsigned lv = from_level_; lv < seg_.depth; ++lv) {
        const uint32_t word = idx >> 6;
        const uint64_t bit = uint64_t{1} << (idx & 63);
        if (!(seg_.levels[lv][word].load (std::memory_order_seq_cst) & bit))
            seg_.levels[lv][word].fetch_or (bit, std::memory_order_seq_cst);
        idx = word;
    }
    const uint32_t seg_bit = uint32_t{1} << seg_.index;
    if (!(_free_segments.load (std::memory_order_seq_cst) & seg_bit))
        _free_segments.fetch_or (seg_bit, std::memory_order_seq_cst);
}

void completion_owner_t::clear_summary_if_empty (segment_t &seg_,
                                                 unsigned level_,
                                                 uint32_t child_word_) noexcept
{
    if (level_ < seg_.depth) {
        const uint32_t word = child_word_ >> 6;
        const uint64_t bit = uint64_t{1} << (child_word_ & 63);
        const uint64_t prev = seg_.levels[level_][word].fetch_and (~bit, std::memory_order_seq_cst);
        if (seg_.levels[level_ - 1][child_word_].load (std::memory_order_seq_cst) != 0) {
            propagate_up (seg_, level_, child_word_);
            return;
        }
        if ((prev & ~bit) == 0)
            clear_summary_if_empty (seg_, level_ + 1, word);
    } else {
        const uint32_t seg_bit = uint32_t{1} << seg_.index;
        _free_segments.fetch_and (~seg_bit, std::memory_order_seq_cst);
        if (seg_.levels[seg_.depth - 1][0].load (std::memory_order_seq_cst) != 0) {
            if (!(_free_segments.load (std::memory_order_seq_cst) & seg_bit))
                _free_segments.fetch_or (seg_bit, std::memory_order_seq_cst);
        }
    }
}

void completion_owner_t::mark_free (segment_t &seg_, uint32_t offset_) noexcept
{
    const uint32_t leaf_word = offset_ >> 6;
    const uint64_t leaf_bit = uint64_t{1} << (offset_ & 63);
    seg_.levels[0][leaf_word].fetch_or (leaf_bit, std::memory_order_seq_cst);
    propagate_up (seg_, 1, leaf_word);
}

completion_owner_t::slot_t *completion_owner_t::try_claim_in_segment (segment_t &seg_) noexcept
{
    uint32_t word = 0;
    for (unsigned lv = seg_.depth - 1; lv > 0; --lv) {
        const uint64_t mask = seg_.levels[lv][word].load (std::memory_order_acquire);
        if (!mask) {
            clear_summary_if_empty (seg_, lv + 1, word);
            return nullptr;
        }
        word = (word << 6) | static_cast<uint32_t> (std::countr_zero (mask));
    }
    auto &leaf = seg_.levels[0][word];
    uint64_t mask = leaf.load (std::memory_order_acquire);
    while (mask) {
        const unsigned bit = static_cast<unsigned> (std::countr_zero (mask));
        const uint64_t next = mask & ~(uint64_t{1} << bit);
        if (leaf.compare_exchange_weak (mask, next, std::memory_order_acq_rel,
                                        std::memory_order_acquire)) {
            if (!next)
                clear_summary_if_empty (seg_, 1, word);
            return &seg_.slots[(word << 6) | bit];
        }
    }
    clear_summary_if_empty (seg_, 1, word);
    return nullptr;
}

completion_owner_t::slot_t *completion_owner_t::try_claim_leaf_scan (segment_t &seg_) noexcept
{
    const uint32_t words = uint32_t{1} << seg_.index;
    for (uint32_t w = 0; w < words; ++w) {
        auto &leaf = seg_.levels[0][w];
        uint64_t mask = leaf.load (std::memory_order_acquire);
        while (mask) {
            const unsigned bit = static_cast<unsigned> (std::countr_zero (mask));
            const uint64_t next = mask & ~(uint64_t{1} << bit);
            if (leaf.compare_exchange_weak (mask, next, std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
                if (!next)
                    clear_summary_if_empty (seg_, 1, w);
                return &seg_.slots[(w << 6) | bit];
            }
        }
    }
    return nullptr;
}

void completion_owner_t::release (slot_t *slot_) noexcept
{
    if (!slot_->unpin ())
        return;
    auto *seg = _segments[slot_->segment].load (std::memory_order_acquire);
    mark_free (*seg, slot_->offset);
    _in_use.fetch_sub (1, std::memory_order_release);
}

void completion_owner_t::retire (slot_t *slot_) noexcept
{
    if (slot_->refs.fetch_and (~slot_t::live) & slot_t::live)
        release (slot_);
}

completion_owner_t::slot_t *completion_owner_t::reserve ()
{
    require_submit_open (!_shutdown.load ());
    auto used = _in_use.load (std::memory_order_acquire);
    do {
        if (used >= _slot_limit)
            throw submit_error_t (submit_result_t::out_of_memory, ENOMEM);
    } while (!_in_use.compare_exchange_weak (used, used + 1, std::memory_order_acq_rel,
                                             std::memory_order_acquire));

    slot_t *slot = nullptr;
    try {
        while (!slot) {
            uint32_t free_mask = _free_segments.load (std::memory_order_acquire);
            while (free_mask) {
                const unsigned seg_idx = static_cast<unsigned> (std::countr_zero (free_mask));
                auto *seg = _segments[seg_idx].load (std::memory_order_acquire);
                if (seg) {
                    slot = try_claim_in_segment (*seg);
                    if (slot)
                        break;
                }
                free_mask &= ~(uint32_t{1} << seg_idx);
            }
            if (slot)
                break;

            for (unsigned seg_idx = 0; seg_idx < _segment_count && !slot; ++seg_idx) {
                auto *seg = _segments[seg_idx].load (std::memory_order_acquire);
                if (seg)
                    slot = try_claim_leaf_scan (*seg);
            }
            if (slot)
                break;

            for (unsigned seg_idx = 0; seg_idx < _segment_count; ++seg_idx) {
                if (_segments[seg_idx].load (std::memory_order_acquire))
                    continue;
                auto fresh = std::make_unique<segment_t> (seg_idx);
                segment_t *expected = nullptr;
                if (_segments[seg_idx].compare_exchange_strong (expected, fresh.get ()))
                    fresh.release ();
                _free_segments.fetch_or (uint32_t{1} << seg_idx, std::memory_order_seq_cst);
                break;
            }
        }
    }
    catch (...) {
        _in_use.fetch_sub (1, std::memory_order_release);
        throw;
    }

    slot->generation = key_codec_t::next_generation (slot->generation, slot->segment);
    slot->key = reinterpret_cast<void *> (
      key_codec_t::encode (slot->generation, slot->segment, slot->offset));
    slot->_phase.store (slot_t::submitting);
    // One sentinel protects final cleanup, plus registry and publisher.
    slot->refs.store (slot_t::live | 3);
    if (_shutdown.load ()) {
        retire (slot);
        release (slot);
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
  const std::shared_ptr<completion_entry_t> &entry_) noexcept
{
    auto *slot = std::exchange (_slot, nullptr);
    slot->entry = entry_;
    if (slot->_phase.exchange (slot_t::published) == slot_t::joining)
        slot->_phase.notify_one ();
    const int error = _owner._shutdown.load ();
    if (error && entry_)
        entry_->terminate (error);
    if (!entry_ || error)
        _owner.retire (slot);
    _owner.release (slot);
}

std::shared_ptr<completion_entry_t> completion_owner_t::find (void *context_, bool retire_) noexcept
{
    unsigned seg_idx = 0;
    uint32_t offset = 0;
    if (!key_codec_t::decode (reinterpret_cast<uintptr_t> (context_), _segment_count, seg_idx,
                              offset))
        return {};
    auto *seg = _segments[seg_idx].load (std::memory_order_acquire);
    if (!seg)
        return {};
    auto *slot = &seg->slots[offset];
    if (!slot->pin ())
        return {};
    std::shared_ptr<completion_entry_t> entry;
    if (slot->key == context_) {
        slot->join ();
        entry = slot->entry;
        if (retire_)
            retire (slot);
    }
    release (slot);
    return entry;
}

template <typename Visit> void completion_owner_t::for_each_live (Visit visit_) noexcept
{
    for (unsigned seg_idx = 0; seg_idx < _segment_count; ++seg_idx) {
        auto *seg = _segments[seg_idx].load ();
        if (!seg)
            continue;
        const uint32_t size = key_codec_t::first_segment << seg_idx;
        for (uint32_t i = 0; i < size; ++i) {
            auto *slot = &seg->slots[i];
            if (!slot->pin ())
                continue;
            visit_ (slot);
            release (slot);
        }
    }
}

void completion_owner_t::require_public () const
{
    require_submit_open (!_shutdown.load ());
    if (!_public_owner.load ())
        throw submit_error_t (submit_result_t::invalid_state, EBUSY);
}

bool completion_owner_t::start_async_request (const std::shared_ptr<completion_entry_t> &entry_)
{
    require_public ();
    registration_t registration (*this);
    const bool admitted = entry_->start_request (registration.context ());
    registration.publish (entry_);
    return admitted;
}

void completion_owner_t::release_consumer () noexcept
{
    _draining.store (false);
    if (!_blocking.load () || _public_owner.load ())
        return;
    for_each_live ([] (slot_t *slot_) {
        if (slot_->_phase.load () == slot_t::published && slot_->entry)
            slot_->entry->wake_caller ();
    });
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
    std::vector<std::shared_ptr<completion_entry_t>> retries;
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
        const int receive_errno = zlink_errno ();
        call.reset ();
        blocking_receive = false;
        if (rc == ZLINK_RECV_NO_DATA) {
            for (const auto &entry : retries) {
                if (_shutdown.load ())
                    return processed;
                if (entry->retry ())
                    find (entry->context (), true);
            }
            retries.clear ();
            if (inline_target_ && !inline_target_->settled () && !_public_owner.load ()) {
                blocking_receive = true;
                continue;
            }
            break;
        }
        if (rc != ZLINK_RECV_OK) {
            for (const auto &entry : retries) {
                entry->terminate (receive_errno);
                find (entry->context (), true);
            }
            throw recv_error_t (static_cast<recv_result_t> (rc), receive_errno);
        }

        auto entry = find (completion.user_context);
        if (entry) {
            const auto result = entry->capture (completion);
            if (result == completion_entry_t::capture_result_t::terminal)
                find (entry->context (), true);
            else if (result == completion_entry_t::capture_result_t::retry)
                retries.push_back (std::move (entry));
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
    for_each_live ([this] (slot_t *slot_) {
        // A submit still in Core publishes its own result and observes
        // shutdown directly. Close never waits for it or the consumer.
        if (slot_->_phase.load () == slot_t::published && slot_->entry)
            slot_->entry->terminate (_shutdown.load ());
        retire (slot_);
    });
}

} // namespace zlink::detail
