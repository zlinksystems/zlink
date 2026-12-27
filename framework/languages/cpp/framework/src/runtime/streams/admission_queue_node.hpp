/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/streams/admission_queue_messages.hpp"
#include "runtime/streams/admission_queue_setup.hpp"

#include <zlink/framework/contracts/channels/channel.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>

#include <chrono>
#include <functional>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <stop_token>
#include <unordered_map>

namespace zlink::framework::detail
{
struct app_test_access_t;
class mesh_node_runtime_t;
}

namespace zlink::framework::runtime
{
class location_runtime_t;

namespace admission_queue
{

class queue_node_t : public std::enable_shared_from_this<queue_node_t>
{
  public:
    using clock_t = std::chrono::steady_clock;
    using duration_t = std::chrono::milliseconds;

    struct ports_t
    {
        std::function<std::optional<node_t> ()> local;
        std::function<std::optional<owner_t> ()> owner;
        std::function<task_t<json_t> (const char *, json_t, duration_t)> request;
        std::function<task_t<void> (const release_t &)> release;
        duration_t timeout;
        std::function<clock_t::time_point ()> now = clock_t::now;
        std::function<std::function<void ()> (clock_t::time_point, std::function<void ()>)>
          schedule{};
        std::function<json_t (const connection_t &)> encode_enqueue = write_enqueue;
    };

    queue_node_t (settings_t settings, ports_t ports);
    queue_node_t (settings_t settings,
                  route_client_t routes,
                  std::shared_ptr<detail::mesh_node_runtime_t> mesh,
                  location_runtime_t &locations);

    std::optional<connection_t> connection (std::string_view stream,
                                            const zlink::routing_id_t &rid) const;
    std::uint64_t verify (const connection_t &identity, std::string_view ticket) const;
    bool requires_permit () const { return _settings.global_limit.has_value (); }
    task_t<std::shared_ptr<void>> admit (connection_t connection, std::uint64_t epoch);
    task_t<delivery_value_t> enqueue (connection_t connection,
                                      std::stop_token closed = {},
                                      std::optional<task_t<void>> disconnected = {});
    void stop_enqueues ();
    task_t<std::vector<delivery_t>> report (std::uint32_t limit, std::uint32_t in_flight);
    void used (const connection_t &connection);
    void ended (const connection_t &connection);

  private:
    friend struct detail::app_test_access_t;

    void release (const node_t &node, std::uint64_t epoch, std::uint64_t id) noexcept;
    void clear_epoch ();

    using enqueue_source_t = std::shared_ptr<task_completion_source_t<delivery_value_t>>;

    struct entry_t;
    using entry_ptr = std::shared_ptr<entry_t>;
    using waiting_t = std::list<entry_ptr>;

    struct caller_t;
    using callers_t = std::list<caller_t>;
    using deadlines_t = std::list<callers_t::iterator>;

    struct caller_t
    {
        entry_t *entry;
        clock_t::time_point deadline;
        enqueue_source_t completion;
        deadlines_t::iterator position;
    };

    struct entry_t
    {
        connection_t connection;
        std::stop_token closed;
        std::optional<task_t<void>> disconnected;
        callers_t callers;
        waiting_t::iterator position;
        bool submitted{};

        bool cancelled () const
        {
            return closed.stop_requested () || (disconnected && disconnected->await_ready ());
        }
    };

    void watch_deadlines ();
    void unlink_caller (callers_t::iterator caller, callers_t &removed);
    void expire_callers (std::uint64_t generation);
    void remove_entry (entry_t &entry, callers_t &removed);
    void submit_waiting ();
    static task_t<void>
    request_enqueue (std::shared_ptr<queue_node_t> self, entry_ptr entry, task_t<json_t> request);
    void finish_enqueue (const entry_ptr &entry, result_t<delivery_value_t> result);
    static result_t<delivery_value_t> registration_closed ();
    static result_t<delivery_value_t> registration_timeout ();
    static void cancel (callers_t callers);

    settings_t _settings;
    ports_t _ports;
    mutable std::mutex _mutex;
    std::mutex _enqueue_mutex;
    waiting_t _waiting;
    std::unordered_map<connection_t, entry_ptr, connection_hash_t> _by_connection;
    deadlines_t _deadlines;
    bool _watching{};
    clock_t::time_point _watched_deadline{};
    std::function<void ()> _cancel_watch;
    std::uint64_t _watch_generation{};
    waiting_t _in_flight;
    bool _submitting{};
    bool _stopped{};
    std::uint64_t _epoch{};
    std::uint64_t _last_seq{};
    std::set<std::uint64_t> _pending;
    std::map<std::uint64_t, std::uint64_t> _held;
    std::set<session_t> _used;
    std::set<session_t> _ended;
};

} // namespace admission_queue
} // namespace zlink::framework::runtime
