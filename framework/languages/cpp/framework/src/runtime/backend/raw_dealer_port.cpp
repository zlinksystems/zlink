/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include <zlink/framework/detail/deadline_scheduler.hpp>

#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/Contracts/Messaging/request_result.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/results.hpp>

#include <cerrno>
#include <stdexcept>
#include <utility>

namespace zlink::framework::detail::backend
{
raw_dealer_port_t::raw_dealer_port_t (zlink::dealer_socket_t &socket,
                                      std::shared_ptr<std::mutex> shared_socket_mutex,
                                      zlink::poller_t *shared_poller,
                                      std::uintptr_t poller_slot) :
    raw_dealer_port_t (std::shared_ptr<zlink::dealer_socket_t> (std::shared_ptr<void>{}, &socket),
                       std::move (shared_socket_mutex),
                       shared_poller,
                       poller_slot)
{
}

raw_dealer_port_t::raw_dealer_port_t (std::shared_ptr<zlink::dealer_socket_t> socket,
                                      std::shared_ptr<std::mutex> shared_socket_mutex,
                                      zlink::poller_t *shared_poller,
                                      std::uintptr_t poller_slot) :
    _lifetime (std::move (socket)),
    _owned_poller (shared_poller == nullptr ? std::make_unique<zlink::poller_t> () : nullptr),
    _poller (shared_poller != nullptr ? shared_poller : _owned_poller.get ()),
    _poller_slot (poller_slot == 0 ? 1 : poller_slot),
    _socket (_lifetime.get ()),
    _socket_mutex (shared_socket_mutex ? std::move (shared_socket_mutex)
                                       : std::make_shared<std::mutex> ())
{
    _poller->add (*_lifetime,
                  zlink::poll_event_flag_t::pollin | zlink::poll_event_flag_t::pollout
                    | zlink::poll_event_flag_t::pollcompletion,
                  _poller_slot);
}

task_t<bool> raw_dealer_port_t::send (const raw_message_t &parts)
{
    co_return (co_await send_result (parts)) == zlink::submit_result_t::ok;
}

task_t<zlink::submit_result_t> raw_dealer_port_t::send_result (const raw_message_t &parts)
{
    return send_result (materialize_binding_parts (parts));
}

namespace
{

// A caller can finish before the physical request. Only the binding
// observer releases this drain credit.
class physical_request_credit_t
{
  public:
    explicit physical_request_credit_t (std::shared_ptr<std::atomic_size_t> pending) noexcept :
        _pending (std::move (pending))
    {
        if (_pending)
            _pending->fetch_add (1, std::memory_order_relaxed);
    }

    physical_request_credit_t (physical_request_credit_t &&) noexcept = default;

    ~physical_request_credit_t () { release (); }

    void release () noexcept
    {
        if (_pending) {
            _pending->fetch_sub (1, std::memory_order_release);
            _pending.reset ();
        }
    }

  private:
    std::shared_ptr<std::atomic_size_t> _pending;
};

// The binding's reply timeout starts at admission. A parked dealer request
// keeps the original Framework deadline through both admission and reply.
template <typename TCompletion>
void observe_dealer_request_completion (
  request_submission_stages_t stages,
  TCompletion completion,
  runtime::mesh::service_liveness_registry_t::connection_t admission,
  std::shared_ptr<task_completion_source_t<void>> admitted,
  std::chrono::steady_clock::time_point deadline,
  physical_request_credit_t credit)
{
    if (!stages.admission) {
        observe_request_completion (
          std::move (stages),
          [completion = std::move (completion),
           credit = std::move (credit)] (result_t<raw_request_completion_t> result) mutable {
              credit.release ();
              completion (std::move (result));
          },
          std::move (admission), std::move (admitted));
        return;
    }

    struct pending_t
    {
        explicit pending_t (TCompletion callback) : completion (std::move (callback)) {}

        void finish (result_t<raw_request_completion_t> result)
        {
            if (!settled.exchange (true, std::memory_order_acq_rel))
                completion (std::move (result));
        }

        TCompletion completion;
        std::atomic_bool settled{false};
    };
    auto pending = std::make_shared<pending_t> (std::move (completion));
    auto timer = std::make_shared<deadline_state_t> ();
    deadline_scheduler_t::instance ().schedule (deadline, timer, [weak = std::weak_ptr (pending)] {
        if (const auto current = weak.lock ()) {
            current->finish (detail::boundary_failure<raw_request_completion_t> (
              detail::boundary_error_t::timed_out, "request deadline expired"));
        }
    });
    observe_request_completion (
      std::move (stages),
      [pending = std::move (pending), timer = std::move (timer),
       credit = std::move (credit)] (result_t<raw_request_completion_t> result) mutable {
          credit.release ();
          timer->cancelled.store (true, std::memory_order_release);
          pending->finish (std::move (result));
      },
      std::move (admission), std::move (admitted));
}


task_t<zlink::submit_result_t> await_dealer_send_result (zlink::async_result_t<void> pending)
{
    try {
        co_await std::move (pending);
        co_return zlink::submit_result_t::ok;
    }
    catch (const zlink::submit_error_t &error) {
        co_return runtime::messaging::map_submit_completion_result (error.result ());
    }
}

task_t<void> await_dealer_send_mapped (zlink::async_result_t<void> pending,
                                       const char *failure_context)
{
    try {
        co_await std::move (pending);
        co_return;
    }
    catch (const zlink::submit_error_t &error) {
        if (runtime::messaging::is_submit_message_too_large (error))
            throw framework_exception_t (framework_error_kind_t::rejected, failure_context);
        throw runtime::messaging::map_submit_result_exception (
          runtime::messaging::map_submit_completion_result (error.result ()), failure_context);
    }
}

// Admits one built send and maps its pending completion; shared by the one-part and multi-part sends.
task_t<void> finish_send_mapped (zlink::send_submit_operation_t operation,
                                 const char *failure_context)
{
    try {
        auto submission = std::move (operation).async ();
        auto pending = take_submission_admission (submission);
        if (!pending)
            return task_t<void> (result_t<void>::success ());
        return await_dealer_send_mapped (std::move (*pending), failure_context);
    }
    catch (const zlink::submit_error_t &error) {
        return task_t<void> (detail::result_access_t::failure<void> (
          runtime::messaging::map_submit_error_exception (error, failure_context)));
    }
}

task_t<void> terminated_send_mapped (const char *failure_context)
{
    return task_t<void> (
      detail::result_access_t::failure<void> (runtime::messaging::map_submit_result_exception (
        zlink::submit_result_t::terminated, failure_context)));
}

} // namespace

task_t<zlink::submit_result_t>
raw_dealer_port_t::send_result (std::vector<zlink::message_t> messages)
{
    if (messages.empty ())
        throw std::invalid_argument ("raw dealer send requires message parts");
    try {
        auto *socket = _socket.load (std::memory_order_acquire);
        if (!socket)
            return task_t<zlink::submit_result_t> (
              result_t<zlink::submit_result_t>::success (zlink::submit_result_t::terminated));
        auto operation = std::move (socket->send ()).message (messages[0]);
        for (std::size_t index = 1; index < messages.size (); ++index)
            operation = std::move (operation).message (messages[index]);
        auto submission = std::move (operation).async ();
        auto pending = take_submission_admission (submission);
        if (!pending)
            return task_t<zlink::submit_result_t> (
              result_t<zlink::submit_result_t>::success (zlink::submit_result_t::ok));
        return await_dealer_send_result (std::move (*pending));
    }
    catch (const zlink::submit_error_t &error) {
        return task_t<zlink::submit_result_t> (
          result_t<zlink::submit_result_t>::success (error.result ()));
    }
}

task_t<void> raw_dealer_port_t::send_message_mapped (zlink::message_t message,
                                                     const char *failure_context)
{
    try {
        auto *socket = _socket.load (std::memory_order_acquire);
        if (!socket)
            return terminated_send_mapped (failure_context);
        return finish_send_mapped (std::move (socket->send ()).message (message), failure_context);
    }
    catch (const zlink::submit_error_t &error) {
        return task_t<void> (detail::result_access_t::failure<void> (
          runtime::messaging::map_submit_error_exception (error, failure_context)));
    }
}

task_t<raw_request_completion_t>
raw_dealer_port_t::request (const raw_message_t &parts,
                            std::chrono::milliseconds timeout,
                            runtime::mesh::service_liveness_registry_t::connection_t admission,
                            std::shared_ptr<task_completion_source_t<void>> admitted,
                            std::optional<std::chrono::steady_clock::time_point> deadline,
                            std::shared_ptr<std::atomic_size_t> pending)
{
    return request (materialize_binding_parts (parts), timeout, std::move (admission),
                    std::move (admitted), deadline, std::move (pending));
}

task_t<raw_request_completion_t>
raw_dealer_port_t::request (std::vector<zlink::message_t> messages,
                            std::chrono::milliseconds timeout,
                            runtime::mesh::service_liveness_registry_t::connection_t admission,
                            std::shared_ptr<task_completion_source_t<void>> admitted,
                            std::optional<std::chrono::steady_clock::time_point> deadline,
                            std::shared_ptr<std::atomic_size_t> pending)
try {
    physical_request_credit_t credit (std::move (pending));
    if (messages.empty () || timeout <= std::chrono::milliseconds::zero ())
        throw std::invalid_argument ("raw dealer request requires parts and timeout");
    const auto wait_owner = detail::current_wait_owner ();
    const auto expires_at = deadline ? *deadline : std::chrono::steady_clock::now () + timeout;
    auto source = std::make_shared<task_completion_source_t<raw_request_completion_t>> ();
    auto observation = source->task ();
    observe_raw_request_admission_failure (observation, admitted);
    auto *socket = _socket.load (std::memory_order_acquire);
    if (!socket) {
        source->complete (detail::boundary_failure<raw_request_completion_t> (
          detail::boundary_error_t::shutdown, "raw dealer is closed"));
        return observation;
    }
    if (wait_owner.stop_requested ()) {
        source->complete (detail::result_access_t::failure<raw_request_completion_t> (
          detail::make_cancellation_exception ("request was cancelled")));
        return observation;
    }
    try {
        auto operation = std::move (socket->request ()).message (messages[0]);
        for (std::size_t index = 1; index < messages.size (); ++index)
            operation = std::move (operation).message (messages[index]);
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
          expires_at - std::chrono::steady_clock::now ());
        if (remaining <= std::chrono::milliseconds::zero ()) {
            source->complete (detail::boundary_failure<raw_request_completion_t> (
              detail::boundary_error_t::timed_out, "request deadline expired"));
            return observation;
        }
        auto stages =
          submit_request_once ([&] { return std::move (operation).timeout (remaining).async (); });
        observe_dealer_request_completion (
          std::move (stages),
          [source] (result_t<raw_request_completion_t> completion) {
              source->complete (std::move (completion));
          },
          std::move (admission), admitted, expires_at, std::move (credit));
    }
    catch (const zlink::submit_error_t &error) {
        source->complete (
          raw_request_failure_result (error, raw_request_failure_phase_t::initial_admission));
    }
    catch (...) {
        source->complete (detail::current_exception_result<raw_request_completion_t> ());
    }
    return observation;
}
catch (...) {
    return task_t<raw_request_completion_t> (
      detail::current_exception_result<raw_request_completion_t> ());
}

void raw_dealer_port_t::request_message (
  zlink::message_t message,
  std::chrono::milliseconds timeout,
  runtime::mesh::service_liveness_registry_t::connection_t admission,
  std::shared_ptr<task_completion_source_t<void>> admitted,
  std::optional<std::chrono::steady_clock::time_point> deadline,
  detail::request_callback_t<const result_t<raw_request_completion_t> &> completion,
  std::shared_ptr<std::atomic_size_t> pending)
{
    physical_request_credit_t credit (std::move (pending));
    auto finish = [completion = std::move (completion),
                   admitted] (const result_t<raw_request_completion_t> &result) mutable {
        if (admitted && (!result || result.value ().terminal != zlink::request_result_t::ok))
            admitted->complete (raw_request_admission_failure (result));
        completion (result);
    };
    try {
        if (timeout <= std::chrono::milliseconds::zero ())
            throw std::invalid_argument ("raw dealer request requires positive timeout");
        const auto wait_owner = detail::current_wait_owner ();
        const auto expires_at = deadline ? *deadline : std::chrono::steady_clock::now () + timeout;
        auto *socket = _socket.load (std::memory_order_acquire);
        if (!socket) {
            finish (detail::boundary_failure<raw_request_completion_t> (
              detail::boundary_error_t::shutdown, "raw dealer is closed"));
            return;
        }
        if (wait_owner.stop_requested ()) {
            finish (detail::result_access_t::failure<raw_request_completion_t> (
              detail::make_cancellation_exception ("request was cancelled")));
            return;
        }
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
          expires_at - std::chrono::steady_clock::now ());
        if (remaining <= std::chrono::milliseconds::zero ()) {
            finish (detail::boundary_failure<raw_request_completion_t> (
              detail::boundary_error_t::timed_out, "request deadline expired"));
            return;
        }
        auto stages = submit_request_once ([&] {
            auto operation = std::move (socket->request ()).message (message);
            return std::move (operation).timeout (remaining).async ();
        });
        observe_dealer_request_completion (
          std::move (stages),
          [finish = std::move (finish)] (result_t<raw_request_completion_t> result) mutable {
              finish (result);
          },
          std::move (admission), std::move (admitted), expires_at, std::move (credit));
    }
    catch (const zlink::submit_error_t &error) {
        finish (raw_request_failure_result (error, raw_request_failure_phase_t::initial_admission));
    }
    catch (...) {
        finish (detail::current_exception_result<raw_request_completion_t> ());
    }
}

std::optional<raw_message_t> raw_dealer_port_t::try_receive ()
{
    std::lock_guard lock (*_socket_mutex);
    auto *socket = _socket.load (std::memory_order_acquire);
    if (!socket) {
        return std::nullopt;
    }
    // Only a poller's owner waits on it. A shared transport poller belongs to the runtime
    // worker, so this port reads its socket directly and the non-blocking receive below
    // reports an empty socket.
    if (_owned_poller) {
        zlink::poll_event_t event;
        if (_poller->wait (&event, 1, std::chrono::milliseconds::zero ()) != 1
            || event.slot != _poller_slot
            || (static_cast<short> (event.revents)
                & static_cast<short> (zlink::poll_event_flag_t::pollin))
                 == 0) {
            return std::nullopt;
        }
    }
    const auto result = socket->recv (_received, zlink::recv_flags_t::dontwait);
    if (result == static_cast<int> (zlink::recv_result_t::no_data)
        || result == static_cast<int> (zlink::recv_result_t::busy)
        || (result == -1 && (errno == EAGAIN || errno == EWOULDBLOCK))) {
        return std::nullopt;
    }
    if (result != 0) {
        throw std::runtime_error ("raw dealer receive failed");
    }
    binding_received_release_t received_release (_received);
    auto parts = copy_binding_parts (_received.parts ());
    return parts;
}

void raw_dealer_port_t::close ()
{
    std::lock_guard lock (*_socket_mutex);
    auto *socket = _socket.load (std::memory_order_acquire);
    if (_owned_poller) {
        _owned_poller->close ();
    } else if (socket != nullptr) {
        _poller->remove (*socket);
    }
    _socket.store (nullptr, std::memory_order_release);
}

} // namespace zlink::framework::detail::backend
