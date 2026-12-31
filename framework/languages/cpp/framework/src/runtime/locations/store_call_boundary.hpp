/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/execution/infrastructure_wait_guard.hpp"

#include <zlink/framework/contracts/dispatch/task.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <utility>

namespace zlink::framework::runtime
{

// The provider terminal owns the provider, its input, and the call state.
// The call state holds a weak reference to the logical result.
template <typename Provider> class store_call_boundary_t
{
  public:
    explicit store_call_boundary_t (Provider &provider) :
        _borrowed (&provider), _renewal_gate (std::make_shared<renewal_gate_t> ())
    {
    }

    store_call_boundary_t (std::shared_ptr<Provider> provider,
                           std::stop_token shutdown,
                           std::shared_ptr<std::atomic_bool> handed_off,
                           std::stop_token renewal = {}) :
        _provider (std::move (provider)),
        _shutdown (shutdown),
        _renewal (renewal),
        _handed_off (std::move (handed_off)),
        _renewal_gate (std::make_shared<renewal_gate_t> ())
    {
    }

    store_call_boundary_t for_renewal () const
    {
        auto result = *this;
        result._is_renewal = true;
        return result;
    }

    bool wait_for_renewals_until (std::chrono::steady_clock::time_point deadline_at) const noexcept
    {
        if (!_renewal_gate)
            return true;
        const bool drained = _renewal_gate->wait_until (deadline_at);
        if (!drained) {
            if (_handed_off)
                _handed_off->store (true);
            return false;
        }
        return !_handed_off || !_handed_off->load ();
    }

    template <typename T, typename Start> task_t<T> invoke (Start start)
    {
        const auto &stop = _is_renewal ? _renewal : _shutdown;
        if (stop.stop_requested ())
            return task_t<T> (expired<T> ());
        auto provider = _provider.lock ();
        if (!provider && _borrowed)
            provider = std::shared_ptr<Provider> (std::shared_ptr<Provider>{}, _borrowed);
        if (!provider)
            return task_t<T> (expired<T> ());
        return invoke_owned<T> (std::move (provider), _shutdown, _renewal, _is_renewal, _handed_off,
                                _renewal_gate, std::move (start));
    }

  private:
    struct renewal_gate_t
    {
        std::mutex mutex;
        std::condition_variable cv;
        std::size_t active = 0;
        bool closed = false;

        bool try_enter (const std::stop_token &renewal) noexcept
        {
            std::lock_guard<std::mutex> lock (mutex);
            if (closed || renewal.stop_requested ())
                return false;
            ++active;
            return true;
        }

        void leave () noexcept
        {
            {
                std::lock_guard<std::mutex> lock (mutex);
                if (active > 0)
                    --active;
                if (active != 0)
                    return;
            }
            cv.notify_all ();
        }

        bool wait_until (std::chrono::steady_clock::time_point deadline_at) noexcept
        {
            std::unique_lock<std::mutex> lock (mutex);
            closed = true;
            return infrastructure_wait_guard::condition_wait_until (
              cv, lock, deadline_at, [this] { return active == 0; },
              "store_call_boundary_t::wait_for_renewals_until",
              infrastructure_wait_guard::wait_relation_t::dependent_completion);
        }
    };

    template <typename T> static result_t<T> expired ()
    {
        return result_t<T>::failure (framework_error_kind_t::deadline_exceeded,
                                     "Shutdown Store deadline expired");
    }

    template <typename T, typename Start>
    static task_t<T> start_provider (Provider &provider, Start &start)
    {
        try {
            return start (provider);
        }
        catch (...) {
            return task_t<T> (detail::result_access_t::failure<T> (std::current_exception ()));
        }
    }

    template <typename T> static result_t<T> provider_terminal (const result_t<T> &terminal)
    {
        if (const auto *error = terminal.error ();
            error && error->kind () == framework_error_kind_t::deadline_exceeded)
            return result_t<T>::failure (framework_error_kind_t::unavailable, error->what ());
        return terminal;
    }

    enum class call_phase_t
    {
        waiting,
        submitted,
        terminal
    };

    template <typename T> struct call_t
    {
        struct expire_t
        {
            std::weak_ptr<call_t> call;
            std::shared_ptr<std::atomic_bool> handed_off;
            std::stop_token shutdown;
            std::stop_token renewal;
            bool is_renewal = false;

            void operator() () const
            {
                if (is_renewal && (!shutdown.stop_requested () || !renewal.stop_requested ()))
                    return;
                const auto active = call.lock ();
                if (!active)
                    return;
                const auto previous = active->phase.exchange (call_phase_t::terminal);
                if (previous == call_phase_t::terminal)
                    return;
                if (previous == call_phase_t::submitted && handed_off)
                    handed_off->store (true);
                if (active->renewal_gate)
                    active->renewal_gate->leave ();
                if (auto result = active->result.lock ())
                    result->complete (expired<T> ());
            }
        };

        ~call_t ()
        {
            if (renewal_gate && phase.exchange (call_phase_t::terminal) != call_phase_t::terminal)
                renewal_gate->leave ();
        }

        std::atomic<call_phase_t> phase{call_phase_t::waiting};
        std::weak_ptr<detail::application_task_shared_state_t<T>> result;
        std::shared_ptr<renewal_gate_t> renewal_gate;
        std::optional<std::stop_callback<expire_t>> expire;
        std::optional<std::stop_callback<expire_t>> renewal_expire;
    };

    template <typename T> struct observer_t : detail::application_task_shared_state_t<T>
    {
        explicit observer_t (std::shared_ptr<call_t<T>> call) : call (std::move (call)) {}

        // A caller waiting on the result keeps the cutoff registration alive.
        std::shared_ptr<call_t<T>> call;
    };

    template <typename T, typename Start>
    static task_t<T> invoke_owned (std::shared_ptr<Provider> provider,
                                   std::stop_token shutdown,
                                   std::stop_token renewal,
                                   bool is_renewal,
                                   std::shared_ptr<std::atomic_bool> handed_off,
                                   std::shared_ptr<renewal_gate_t> renewal_gate,
                                   Start start)
    {
        auto input = std::make_shared<Start> (std::move (start));
        auto call = std::make_shared<call_t<T>> ();
        auto observer = std::make_shared<observer_t<T>> (call);
        call->result = observer;
        if (is_renewal) {
            if (!renewal_gate || !renewal_gate->try_enter (renewal))
                return task_t<T> (expired<T> ());
            call->renewal_gate = std::move (renewal_gate);
        }
        const auto make_expire = [&] {
            return typename call_t<T>::expire_t{call, handed_off, shutdown, renewal, is_renewal};
        };
        call->expire.emplace (shutdown, make_expire ());
        if (is_renewal)
            call->renewal_expire.emplace (renewal, make_expire ());
        auto waiting = call_phase_t::waiting;
        if (is_renewal && renewal.stop_requested ()) {
            if (call->phase.compare_exchange_strong (waiting, call_phase_t::terminal)) {
                call->renewal_gate->leave ();
                observer->complete (expired<T> ());
            }
        } else if (call->phase.compare_exchange_strong (waiting, call_phase_t::submitted)) {
            // Transitioning to submitted is the logical submission point so a deadline
            // firing during start_provider still marks handed_off. Provider and input stay
            // owned by the terminal observer, and any late result is dropped without re-entering.
            const auto ambient = detail::enter_ambient_context ({}, false);
            auto pending = start_provider<T> (*provider, *input);
            detail::observe_task_terminal (
              pending, [provider = std::move (provider), input = std::move (input),
                        call = std::move (call)] (const result_t<T> &terminal) {
                  if (call->phase.exchange (call_phase_t::terminal) != call_phase_t::submitted)
                      return;
                  if (call->renewal_gate)
                      call->renewal_gate->leave ();
                  if (auto result = call->result.lock ())
                      result->complete (provider_terminal (terminal));
              });
        }
        return detail::task_result_access_t::from_application_state<T> (std::move (observer));
    }

    std::weak_ptr<Provider> _provider;
    Provider *_borrowed = nullptr;
    std::stop_token _shutdown;
    std::stop_token _renewal;
    bool _is_renewal = false;
    std::shared_ptr<std::atomic_bool> _handed_off;
    std::shared_ptr<renewal_gate_t> _renewal_gate;
};

} // namespace zlink::framework::runtime
