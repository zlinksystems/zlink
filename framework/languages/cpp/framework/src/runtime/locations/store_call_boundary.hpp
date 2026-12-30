/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/dispatch/task.hpp>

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
                           std::stop_token renewal = {}) :
        _provider (std::move (provider)),
        _shutdown (shutdown),
        _renewal (renewal),
        _handed_off (std::move (handed_off))
    {
    }

    store_call_boundary_t for_renewal () const
    {
        auto result = *this;
        result._renewal_deadline = _shutdown;
        result._shutdown = _renewal;
        return result;
    }

    template <typename T, typename Start> task_t<T> invoke (Start start)
    {
        if (_shutdown.stop_requested ())
            return task_t<T> (expired<T> ());
        auto provider = _provider.lock ();
        if (!provider && _borrowed)
            provider = std::shared_ptr<Provider> (std::shared_ptr<Provider>{}, _borrowed);
        if (!provider)
            return task_t<T> (expired<T> ());
        return invoke_owned<T> (std::move (provider), _shutdown, _renewal_deadline, _handed_off,
                                std::move (start));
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
                active->phase.notify_all ();
                if (previous == call_phase_t::submitted)
                    handed_off->store (true);
                if (auto result = active->result.lock ())
                    result->complete (expired<T> ());
            }
        };

        // Stop admission before releasing the owner. A submitted renewal still
        // owns its provider call until its reply or the host cleanup deadline.
        struct drain_t
        {
            expire_t expire;
            std::stop_token deadline;

            void operator() () const
            {
                const auto active = expire.call.lock ();
                if (!active)
                    return;
                auto waiting = call_phase_t::waiting;
                if (active->phase.compare_exchange_strong (waiting, call_phase_t::terminal)) {
                    if (auto result = active->result.lock ())
                        result->complete (expired<T> ());
                    return;
                }
                std::stop_callback cutoff (deadline, expire);
                active->phase.wait (call_phase_t::submitted);
            }
        };

        std::atomic<call_phase_t> phase{call_phase_t::waiting};
        std::weak_ptr<detail::application_task_shared_state_t<T>> result;
        std::optional<std::stop_callback<expire_t>> expire;
        std::optional<std::stop_callback<drain_t>> drain;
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
                                   std::stop_token renewal_deadline,
                                   std::shared_ptr<std::atomic_bool> handed_off,
                                   Start start)
    {
        auto input = std::make_shared<Start> (std::move (start));
        auto call = std::make_shared<call_t<T>> ();
        auto observer = std::make_shared<observer_t<T>> (call);
        call->result = observer;
        typename call_t<T>::expire_t expire{call, std::move (handed_off)};
        if (renewal_deadline.stop_possible ())
            call->drain.emplace (shutdown, typename call_t<T>::drain_t{expire, renewal_deadline});
        else
            call->expire.emplace (shutdown, expire);
        auto waiting = call_phase_t::waiting;
        if (call->phase.compare_exchange_strong (waiting, call_phase_t::submitted)) {
            const auto ambient = detail::enter_ambient_context ({}, false);
            auto pending = start_provider<T> (*provider, *input);
            detail::observe_task_terminal (
              pending, [provider = std::move (provider), input = std::move (input),
                        call = std::move (call)] (const result_t<T> &terminal) {
                  if (call->phase.exchange (call_phase_t::terminal) != call_phase_t::submitted)
                      return;
                  call->phase.notify_all ();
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
    std::stop_token _renewal_deadline;
    std::shared_ptr<std::atomic_bool> _handed_off;
};

} // namespace zlink::framework::runtime
