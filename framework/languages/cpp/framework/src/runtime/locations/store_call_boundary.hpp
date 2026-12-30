/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/dispatch/task.hpp>

#include "renewal_gate.hpp"
#include <atomic>
#include <memory>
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
    explicit store_call_boundary_t (Provider &provider) : _borrowed (&provider) {}

    store_call_boundary_t (std::shared_ptr<Provider> provider,
                           std::stop_token shutdown,
                           std::shared_ptr<std::atomic_bool> handed_off,
                           std::shared_ptr<renewal_gate_t> renewal = {}) :
        _provider (std::move (provider)),
        _shutdown (shutdown),
        _renewal (std::move (renewal)),
        _handed_off (std::move (handed_off))
    {
    }

    store_call_boundary_t for_renewal () const
    {
        auto result = *this;
        result._is_renewal = true;
        return result;
    }

    template <typename T, typename Start> task_t<T> invoke (Start start)
    {
        if (!_is_renewal && _shutdown.stop_requested ())
            return task_t<T> (expired<T> ());
        auto provider = _provider.lock ();
        if (!provider && _borrowed)
            provider = std::shared_ptr<Provider> (std::shared_ptr<Provider>{}, _borrowed);
        if (!provider)
            return task_t<T> (expired<T> ());
        const auto gate = _is_renewal ? _renewal : nullptr;
        return invoke_owned<T> (std::move (provider), gate ? gate->cutoff () : _shutdown,
                                _handed_off, std::move (start), gate);
    }

  private:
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

            void operator() () const
            {
                const auto active = call.lock ();
                if (!active)
                    return;
                const auto previous = active->phase.exchange (call_phase_t::terminal);
                if (previous == call_phase_t::terminal)
                    return;
                if (previous == call_phase_t::submitted)
                    handed_off->store (true);
                if (auto result = active->result.lock ())
                    result->complete (expired<T> ());
            }
        };

        std::atomic<call_phase_t> phase{call_phase_t::waiting};
        std::weak_ptr<detail::application_task_shared_state_t<T>> result;
        std::optional<std::stop_callback<expire_t>> expire;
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
                                   std::shared_ptr<std::atomic_bool> handed_off,
                                   Start start,
                                   std::shared_ptr<renewal_gate_t> gate)
    {
        if (gate && !gate->admit ())
            return task_t<T> (expired<T> ());
        auto finish = [gate] (renewal_gate_t *) { gate->finish (); };
        std::unique_ptr<renewal_gate_t, decltype (finish)> admission (gate.get (), finish);
        auto input = std::make_shared<Start> (std::move (start));
        auto call = std::make_shared<call_t<T>> ();
        auto observer = std::make_shared<observer_t<T>> (call);
        call->result = observer;
        call->expire.emplace (shutdown, typename call_t<T>::expire_t{call, std::move (handed_off)});
        auto waiting = call_phase_t::waiting;
        if (call->phase.compare_exchange_strong (waiting, call_phase_t::submitted)) {
            const auto ambient = detail::enter_ambient_context ({}, false);
            auto pending = start_provider<T> (*provider, *input);
            detail::observe_task_terminal (
              pending,
              [provider = std::move (provider), input = std::move (input), call = std::move (call),
               admission = std::move (admission)] (const result_t<T> &terminal) mutable {
                  if (call->phase.exchange (call_phase_t::terminal) == call_phase_t::submitted) {
                      if (auto result = call->result.lock ())
                          result->complete (provider_terminal (terminal));
                  }
                  if (admission) {
                      input.reset ();
                      provider.reset ();
                      admission.reset ();
                  }
              });
        }
        return detail::task_result_access_t::from_application_state<T> (std::move (observer));
    }

    std::weak_ptr<Provider> _provider;
    Provider *_borrowed = nullptr;
    std::stop_token _shutdown;
    std::shared_ptr<renewal_gate_t> _renewal;
    bool _is_renewal = false;
    std::shared_ptr<std::atomic_bool> _handed_off;
};

} // namespace zlink::framework::runtime
