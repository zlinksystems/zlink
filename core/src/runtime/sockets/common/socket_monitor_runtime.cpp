/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "sockets/common/socket_runtime.hpp"
#include "core/control_runtime.hpp"

#ifdef ZLINK_BUILD_TESTS
namespace
{
std::atomic<zlink::monitor_enqueue_test_hook_fn> g_monitor_enqueue_hook (NULL);
std::atomic<void *> g_monitor_enqueue_userdata (NULL);
}

void zlink::test_set_monitor_enqueue_hook (monitor_enqueue_test_hook_fn hook_,
                                           void *userdata_)
{
    if (!hook_)
        g_monitor_enqueue_hook.store (NULL, std::memory_order_release);
    g_monitor_enqueue_userdata.store (userdata_, std::memory_order_release);
    if (hook_)
        g_monitor_enqueue_hook.store (hook_, std::memory_order_release);
}
#endif

namespace
{
std::string make_monitor_ready_key (const zlink::endpoint_uri_pair_t &endpoint_uri_pair_,
                                     const unsigned char *routing_id_,
                                     size_t routing_id_size_,
                                     uint64_t transport_pair_id_,
                                     uint64_t transport_pair_generation_)
{
    std::string key = endpoint_uri_pair_.identifier ();
    if (key.empty ())
        key = endpoint_uri_pair_.remote;
    key.push_back ('\0');
    if (transport_pair_id_ != 0) {
        // A paired transport has one public-ready identity whether it owns one
        // Application lane or a ROUTER-ROUTER Application/Completion pair.
        // The two ROUTER lanes can learn the peer RID at different times, so
        // the ready key must not split when one lane reports an empty RID.
        key.append (reinterpret_cast<const char *> (&transport_pair_id_),
                    sizeof (transport_pair_id_));
        key.append (reinterpret_cast<const char *> (&transport_pair_generation_),
                    sizeof (transport_pair_generation_));
    } else {
        if (routing_id_ && routing_id_size_ > 0)
            key.append (reinterpret_cast<const char *> (routing_id_),
                        routing_id_size_);
        key.push_back ('\0');
        const uint64_t connection_id = endpoint_uri_pair_.connection_id.load ();
        key.append (reinterpret_cast<const char *> (&connection_id),
                    sizeof (connection_id));
    }
    return key;
}

std::string
make_monitor_ready_endpoint_prefix (const zlink::endpoint_uri_pair_t &endpoint_uri_pair_)
{
    std::string prefix = endpoint_uri_pair_.identifier ();
    if (prefix.empty ())
        prefix = endpoint_uri_pair_.remote;
    prefix.push_back ('\0');
    return prefix;
}

// A count-two ROUTER-ROUTER pair is identified by its pair id and generation.
// The peer routing id is deliberately left out: the two lanes can learn the
// peer identity at different moments, and a key that included it would split
// the pair into two half-ready entries that never complete. Count-one pairs do
// not enter this accumulator.
std::string make_transport_pair_ready_key (
  const zlink::endpoint_uri_pair_t &endpoint_uri_pair_,
  uint64_t pair_id_,
  uint64_t generation_)
{
    std::string key = make_monitor_ready_endpoint_prefix (endpoint_uri_pair_);
    key.push_back ('\0');
    key.append (reinterpret_cast<const char *> (&pair_id_), sizeof (pair_id_));
    key.append (reinterpret_cast<const char *> (&generation_), sizeof (generation_));
    return key;
}

}

uint32_t zlink::socket_monitor_runtime_t::ready_count () const
{
    return static_cast<uint32_t> (ready_connections.size ());
}

bool zlink::socket_monitor_runtime_t::mark_ready_connection (
  const endpoint_uri_pair_t &endpoint_uri_pair_,
  const unsigned char *routing_id_,
  size_t routing_id_size_,
  uint32_t *ready_count_out_,
  uint64_t transport_pair_id_,
  uint64_t transport_pair_generation_)
{
    const bool inserted =
      ready_connections
        .insert (make_monitor_ready_key (endpoint_uri_pair_, routing_id_, routing_id_size_,
                                         transport_pair_id_, transport_pair_generation_))
        .second;
    if (inserted && ready_count_out_)
        *ready_count_out_ = ready_count ();
    return inserted;
}

bool zlink::socket_monitor_runtime_t::erase_ready_connection (
  const endpoint_uri_pair_t &endpoint_uri_pair_,
  const unsigned char *routing_id_,
  size_t routing_id_size_,
  uint32_t *ready_count_out_,
  uint64_t transport_pair_id_,
  uint64_t transport_pair_generation_)
{
    const bool erased = ready_connections.erase (make_monitor_ready_key (
                          endpoint_uri_pair_, routing_id_, routing_id_size_,
                          transport_pair_id_, transport_pair_generation_))
                        != 0;
    if (erased && ready_count_out_)
        *ready_count_out_ = ready_count ();
    return erased;
}

bool zlink::socket_monitor_runtime_t::mark_transport_pair_lane_ready (
  const endpoint_uri_pair_t &endpoint_uri_pair_,
  transport_lane_t lane_,
  uint64_t pair_id_,
  uint64_t generation_)
{
    const std::string key =
      make_transport_pair_ready_key (endpoint_uri_pair_, pair_id_, generation_);
    uint8_t &lanes = transport_pair_ready_lanes[key];
    lanes |= lane_ == transport_lane_completion ? 0x02 : 0x01;
    if (lanes != 0x03)
        return false;

    transport_pair_ready_lanes.erase (key);
    return true;
}

bool zlink::socket_monitor_runtime_t::erase_transport_pair_readiness (
  const endpoint_uri_pair_t &endpoint_uri_pair_,
  uint64_t pair_id_,
  uint64_t generation_)
{
    if (pair_id_ == 0 || generation_ == 0)
        return false;
    return transport_pair_ready_lanes.erase (make_transport_pair_ready_key (
             endpoint_uri_pair_, pair_id_, generation_))
           != 0;
}


void zlink::socket_monitor_runtime_t::reset_worker_state (
  uint64_t hwm_bytes_, uint64_t event_accounted_bytes_)
{
    scoped_lock_t lock (queue_sync);
    queue.clear ();
    queue_hwm_bytes = hwm_bytes_;
    queue_accounted_bytes = 0;
    event_accounted_bytes = event_accounted_bytes_;
    queue_stop = false;
}

void zlink::socket_monitor_runtime_t::start_task (uint64_t task_id_)
{
    scoped_lock_t lock (queue_sync);
    task_id = task_id_;
}

bool zlink::socket_monitor_runtime_t::copy_worker_event (socket_monitor_event_record_t *out_)
{
    if (!out_)
        return false;

    scoped_lock_t lock (queue_sync);
    if (queue_stop || queue.empty ())
        return false;

    // Keep the admitted front record until delivery commits. Both a failed
    // PAIR send and a throwing copy leave the same record available to retry.
    *out_ = queue.front ();
    return true;
}

void zlink::socket_monitor_runtime_t::schedule_worker_task_locked (control_runtime_t *runtime_,
                                                                   uint32_t delay_ms_)
{
    if (queue_stop || queue.empty () || task_id == 0)
        return;
    zlink_assert (runtime_);
    const int rc = runtime_->schedule_task_after (task_id, delay_ms_);
    zlink_assert (rc == 0);
}

void zlink::socket_monitor_runtime_t::retry_worker_events (control_runtime_t *runtime_)
{
    scoped_lock_t lock (queue_sync);
    schedule_worker_task_locked (runtime_, 10);
}

void zlink::socket_monitor_runtime_t::complete_worker_event ()
{
    scoped_lock_t lock (queue_sync);
    zlink_assert (!queue.empty ());
    zlink_assert (queue_accounted_bytes >= event_accounted_bytes);
    queue.pop_front ();
    queue_accounted_bytes -= event_accounted_bytes;
    queue_cv.broadcast ();
}

void zlink::socket_monitor_runtime_t::enqueue_worker_event (
  const socket_monitor_event_record_t &record_, control_runtime_t *runtime_)
{
#ifdef ZLINK_BUILD_TESTS
    const monitor_enqueue_test_hook_fn hook =
      g_monitor_enqueue_hook.load (std::memory_order_acquire);
    if (hook)
        hook (g_monitor_enqueue_userdata.load (std::memory_order_acquire));
#endif
    scoped_lock_t lock (queue_sync);
    const bool has_capacity = queue_accounted_bytes == 0
                              || (event_accounted_bytes <= queue_hwm_bytes
                                  && queue_accounted_bytes
                                       <= queue_hwm_bytes - event_accounted_bytes);
    if (queue_stop || (!has_capacity && lossy.load (std::memory_order_acquire)))
        return;
    queue.push_back (record_);
    queue_accounted_bytes += event_accounted_bytes;
    schedule_worker_task_locked (runtime_, 0);
}

void zlink::socket_monitor_runtime_t::wait_worker_capacity ()
{
    if (lossy.load (std::memory_order_acquire))
        return;

    scoped_lock_t lock (queue_sync);
    //  A single record may exceed the budget by itself.
    while (!queue_stop && !lossy.load (std::memory_order_acquire)
           && queue.size () > 1 && queue_accounted_bytes > queue_hwm_bytes)
        (void) queue_cv.wait (&queue_sync, -1);
}

uint64_t zlink::socket_monitor_runtime_t::retire_task ()
{
    scoped_lock_t lock (queue_sync);
    // Seal wake requests before remove_task joins the callback. Accounting
    // remains intact until that callback has completed its current record.
    queue_stop = true;
    const uint64_t retired = task_id;
    task_id = 0;
    queue_cv.broadcast ();
    return retired;
}

void zlink::socket_monitor_runtime_t::stop_task ()
{
    (void) retire_task ();
    scoped_lock_t lock (queue_sync);
    queue.clear ();
    queue_accounted_bytes = 0;
}
