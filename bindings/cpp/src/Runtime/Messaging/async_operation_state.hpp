/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_CPP_RUNTIME_MESSAGING_ASYNC_OPERATION_STATE_HPP_INCLUDED
#define ZLINK_CPP_RUNTIME_MESSAGING_ASYNC_OPERATION_STATE_HPP_INCLUDED

#include <zlink/Contracts/Messaging/operation_contracts.hpp>

#include <atomic>
#include <exception>
#include <functional>
#include <type_traits>
#include <optional>
#include <stdexcept>
#include <utility>

namespace zlink::detail
{

class async_resume_slot_t
{
  public:
    async_resume_slot_t () noexcept : _continuation (nullptr) {}

    explicit async_resume_slot_t (std::coroutine_handle<> continuation_) :
        _continuation (continuation_.address ())
    {
    }

    void bind (std::coroutine_handle<> continuation_) noexcept
    {
        _continuation.store (continuation_.address (), std::memory_order_release);
    }

    void abandon (std::coroutine_handle<> continuation_) noexcept
    {
        void *expected = continuation_.address ();
        (void) _continuation.compare_exchange_strong (
          expected, nullptr, std::memory_order_acq_rel, std::memory_order_acquire);
    }

    void resume () noexcept
    {
        void *const address = _continuation.exchange (nullptr, std::memory_order_acq_rel);
        if (address)
            std::coroutine_handle<>::from_address (address).resume ();
    }

  private:
    std::atomic<void *> _continuation;
};

inline void resume_async_slot (std::shared_ptr<async_resume_slot_t> slot_,
                               async_continuation_scheduler_t scheduler_) noexcept
{
    if (!slot_)
        return;
    if (!scheduler_) {
        slot_->resume ();
        return;
    }
    try {
        const std::shared_ptr<async_resume_slot_t> scheduled_slot = slot_;
        scheduler_ ([scheduled_slot] { scheduled_slot->resume (); });
    }
    catch (...) {
        slot_->resume ();
    }
}

class immediate_send_result_t final : public async_result_state_t<void>
{
  public:
    bool ready () const noexcept override { return true; }

    bool suspend (std::coroutine_handle<>,
                  async_continuation_scheduler_t) override
    {
        // Already terminal: the awaiter must resume without suspending.
        return false;
    }

    void take () override
    {
        if (_consumed)
            throw std::logic_error ("async result was already consumed");
        _consumed = true;
    }

    void detach () noexcept override {}
    void abandon (std::coroutine_handle<>) noexcept override {}

  private:
    bool _consumed = false;
};

// A single consumer publishes the scheduler before installing its slot.
// Completion either observes that slot or makes suspend return false.
template <typename T>
class async_operation_state_t final : public async_result_state_t<T>
{
  public:
    void bind_lifetime (const std::shared_ptr<void> &lifetime_) noexcept
    {
        _lifetime = lifetime_;
    }

    void set_detach_handler (std::function<void ()> handler_)
    {
        _detach_handler = std::move (handler_);
    }

    bool ready () const noexcept override { return _state.load () == terminal; }

    bool suspend (std::coroutine_handle<> continuation_,
                  async_continuation_scheduler_t scheduler_) override
    {
        if (ready ())
            return false;
        _slot.bind (continuation_);
        _scheduler = std::move (scheduler_);
        auto expected = open;
        if (_state.compare_exchange_strong (expected, waiting))
            return true;
        if (expected != terminal)
            throw std::logic_error ("async result already has a consumer");
        return false;
    }

    T take () override
    {
        if (!ready ())
            throw std::logic_error ("async result is not complete");
        if (std::exchange (_consumed, true))
            throw std::logic_error ("async result was already consumed");
        if (_failure)
            std::rethrow_exception (_failure);
        if constexpr (!std::is_void_v<T>)
            return std::move (_value.value ());
    }

    void detach () noexcept override
    {
        auto state = _state.load ();
        while (state == open || state == waiting) {
            if (_state.compare_exchange_weak (state, detached)) {
                _scheduler = {};
                if (_detach_handler)
                    _detach_handler ();
                return;
            }
        }
    }

    void abandon (std::coroutine_handle<> continuation_) noexcept override
    {
        _slot.abandon (continuation_);
        detach ();
    }

    template <typename... Args> bool complete (Args &&...args_) noexcept
    {
        return finish ([&] {
            if constexpr (!std::is_void_v<T>)
                _value.emplace (std::forward<Args> (args_)...);
        });
    }

    bool fail (std::exception_ptr failure_) noexcept
    {
        return finish ([&] { _failure = std::move (failure_); });
    }

  private:
    template <typename Store> bool finish (Store &&store_) noexcept
    {
        if (_claimed.test_and_set ())
            return false;
        try {
            store_ ();
        }
        catch (...) {
            _failure = std::current_exception ();
        }
        if (_state.exchange (terminal) == waiting) {
            auto slot = std::shared_ptr<async_resume_slot_t> (_lifetime.lock (), &_slot);
            resume_async_slot (std::move (slot), std::move (_scheduler));
        }
        return true;
    }

    enum state_t { open, waiting, detached, terminal };
    std::atomic<state_t> _state{open};
    std::atomic_flag _claimed{};
    bool _consumed = false;
    std::optional<std::conditional_t<std::is_void_v<T>, bool, T>> _value;
    std::exception_ptr _failure;
    std::weak_ptr<void> _lifetime;
    async_resume_slot_t _slot;
    async_continuation_scheduler_t _scheduler;
    std::function<void ()> _detach_handler;
};

} // namespace zlink::detail

#endif
