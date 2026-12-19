/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include <zlink/framework/contracts/dispatch/request_task.hpp>

#include "runtime/backend/raw_route_port.hpp"

#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/received.hpp>

#include <memory>
#include <atomic>
#include <mutex>

namespace zlink
{
class dealer_socket_t;
}

namespace zlink::framework::detail::backend
{

struct dealer_deadline_index_t;

class raw_dealer_port_t
{
  public:
    explicit raw_dealer_port_t (zlink::dealer_socket_t &socket,
                                std::shared_ptr<std::mutex> shared_socket_mutex = {},
                                zlink::poller_t *shared_poller = nullptr,
                                std::uintptr_t poller_slot = 1);
    raw_dealer_port_t (std::shared_ptr<zlink::dealer_socket_t> socket,
                       std::shared_ptr<std::mutex> shared_socket_mutex,
                       zlink::poller_t *shared_poller,
                       std::uintptr_t poller_slot);

    task_t<bool> send (const raw_message_t &parts);
    task_t<zlink::submit_result_t> send_result (const raw_message_t &parts);
    task_t<raw_request_completion_t>
    request (const raw_message_t &parts,
             std::chrono::milliseconds timeout,
             runtime::mesh::service_liveness_registry_t::connection_t admission = {},
             std::shared_ptr<task_completion_source_t<void>> admitted = {},
             std::optional<std::chrono::steady_clock::time_point> deadline = {},
             std::shared_ptr<std::atomic_size_t> pending = {});
    task_t<zlink::submit_result_t> send_result (std::vector<zlink::message_t> messages);
    task_t<void> send_message_mapped (zlink::message_t message, const char *failure_context);
    task_t<raw_request_completion_t>
    request (std::vector<zlink::message_t> messages,
             std::chrono::milliseconds timeout,
             runtime::mesh::service_liveness_registry_t::connection_t admission = {},
             std::shared_ptr<task_completion_source_t<void>> admitted = {},
             std::optional<std::chrono::steady_clock::time_point> deadline = {},
             std::shared_ptr<std::atomic_size_t> pending = {},
             bool count_only_when_admitted = false);
    void request_message (
      zlink::message_t message,
      std::chrono::milliseconds timeout,
      runtime::mesh::service_liveness_registry_t::connection_t admission,
      std::shared_ptr<task_completion_source_t<void>> admitted,
      std::optional<std::chrono::steady_clock::time_point> deadline,
      detail::request_callback_t<const result_t<raw_request_completion_t> &> completion,
      std::shared_ptr<std::atomic_size_t> pending = {},
      bool count_only_when_admitted = false);
    std::optional<raw_message_t> try_receive ();
    void close ();

  private:
    // A submitter can still be using the C++ wrapper when native close wins.
    const std::shared_ptr<zlink::dealer_socket_t> _lifetime;
    std::unique_ptr<zlink::poller_t> _owned_poller;
    zlink::poller_t *_poller;
    std::uintptr_t _poller_slot;
    std::atomic<zlink::dealer_socket_t *> _socket;
    std::shared_ptr<std::mutex> _socket_mutex;
    std::shared_ptr<dealer_deadline_index_t> _deadline_index;
    // Reused for every receive so the binding owns one stable receive buffer.
    zlink::received_t _received;
};

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
struct dealer_deadline_index_probe_result_t
{
    std::size_t expired_count = 0;
    std::size_t inspected_count = 0;
    std::size_t scheduled_delta = 0;
};

dealer_deadline_index_probe_result_t
probe_dealer_deadline_index_10k_for_tests (std::size_t total_entries = 10000);
#endif

} // namespace zlink::framework::detail::backend
