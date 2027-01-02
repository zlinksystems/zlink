/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
#include <atomic>
#include <cstddef>
#include <span>

namespace zlink::framework::runtime::mesh
{
struct service_mailbox_record_t;

// Installed only by the receive ownership fixture, on its ingress thread.
struct receive_path_probe_t
{
    std::size_t classifications = 0;
    std::size_t port_leases = 0;
    void *context = nullptr;
    void (*received) (void *, service_mailbox_record_t &, std::span<const std::byte>) = nullptr;
};
inline thread_local receive_path_probe_t *receive_path_probe = nullptr;

inline std::atomic<std::atomic<std::size_t> *> service_mailbox_record_move_counter{nullptr};

struct service_mailbox_record_move_probe_t
{
    service_mailbox_record_move_probe_t () noexcept = default;
    service_mailbox_record_move_probe_t (const service_mailbox_record_move_probe_t &) noexcept =
      default;
    service_mailbox_record_move_probe_t &
    operator= (const service_mailbox_record_move_probe_t &) noexcept = default;
    service_mailbox_record_move_probe_t (service_mailbox_record_move_probe_t &&) noexcept
    {
        if (auto *counter = service_mailbox_record_move_counter.load (std::memory_order_relaxed))
            counter->fetch_add (1, std::memory_order_relaxed);
    }
    service_mailbox_record_move_probe_t &operator= (service_mailbox_record_move_probe_t &&) noexcept
    {
        if (auto *counter = service_mailbox_record_move_counter.load (std::memory_order_relaxed))
            counter->fetch_add (1, std::memory_order_relaxed);
        return *this;
    }
};
}
#endif
