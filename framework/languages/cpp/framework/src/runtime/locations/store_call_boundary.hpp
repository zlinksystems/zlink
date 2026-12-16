/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/dispatch/task.hpp>

#include <atomic>
#include <memory>
#include <stop_token>
#include <utility>

namespace zlink::framework::runtime
{

// The raw terminal receives only the provider, its input, and a weak
// connection to the logical result. The existing host cutoff closes that
// connection even when the provider never completes.
template <typename Provider> class store_call_boundary_t
{
  public:
    explicit store_call_boundary_t (Provider &provider) : _borrowed (&provider) {}

    store_call_boundary_t (std::shared_ptr<Provider> provider,
                           std::stop_token shutdown,
                           std::shared_ptr<std::atomic_bool> handed_off) :
        _provider (std::move (provider)), _shutdown (shutdown), _handed_off (std::move (handed_off))
    {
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
        return invoke_owned<T> (std::move (provider), _shutdown, _handed_off, std::move (start));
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

    template <typename T> struct observer_t
    {
        std::atomic<call_phase_t> phase{call_phase_t::waiting};
        task_completion_source_t<T> result;
    };

    template <typename T, typename Start>
    static task_t<T> invoke_owned (std::shared_ptr<Provider> provider,
                                   std::stop_token shutdown,
                                   std::shared_ptr<std::atomic_bool> handed_off,
                                   Start start)
    {
        auto input = std::make_shared<Start> (std::move (start));
        auto observer = std::make_shared<observer_t<T>> ();
        std::stop_callback expire (shutdown, [observer, handed_off] {
            const auto previous = observer->phase.exchange (call_phase_t::terminal);
            if (previous == call_phase_t::submitted)
                handed_off->store (true);
            if (previous != call_phase_t::terminal)
                observer->result.complete (expired<T> ());
        });
        auto waiting = call_phase_t::waiting;
        if (observer->phase.compare_exchange_strong (waiting, call_phase_t::submitted)) {
            const auto ambient = detail::enter_ambient_context ({}, false);
            auto pending = start_provider<T> (*provider, *input);
            detail::observe_task_terminal (
              pending, [provider = std::move (provider), input = std::move (input),
                        receiver = std::weak_ptr{observer}] (const result_t<T> &terminal) {
                  if (auto target = receiver.lock ();
                      target
                      && target->phase.exchange (call_phase_t::terminal) == call_phase_t::submitted)
                      target->result.complete (provider_terminal (terminal));
              });
        }
        if constexpr (std::is_void_v<T>) {
            co_await observer->result.task ();
            co_return;
        } else {
            co_return co_await observer->result.task ();
        }
    }

    std::weak_ptr<Provider> _provider;
    Provider *_borrowed = nullptr;
    std::stop_token _shutdown;
    std::shared_ptr<std::atomic_bool> _handed_off;
};

} // namespace zlink::framework::runtime
