/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/peer_owner_tracker.hpp"
#include "runtime/locations/store_time.hpp"

#include <zlink/framework/contracts/locations/stores.hpp>

#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace zlink::framework::runtime
{

struct store_observation_peer_decoders_t
{
    std::optional<owner_lease_found_t> (*decode_owner_lease) (const store_found_t &) = nullptr;
    std::optional<mesh_node_descriptor_t> (*decode_mesh_node) (const std::vector<std::byte> &) =
      nullptr;
};

// Reads the Store time and the issuing counters out of the provider's answers (Location Store §1),
// and forwards owner-lease and MeshNode observations to the optional peer owner observer (§4.1).
//
// An answer counts only for the Store that was known when its request started. A counter shows that
// the Store went back only against a value that had arrived before the read started: the answers of
// concurrent requests can arrive in any order.
class store_observation_t
{
    struct known_store_t;

  public:
    // The counters of single IDs are permanent, so the least recently used one is forgotten beyond
    // this many.
    static constexpr std::size_t remembered_id_counters = 10'000;
    static constexpr std::size_t remembered_scan_cursors = 1024;
    static constexpr std::string_view owner_lease_prefix{"owner-lease\0", 12};
    static constexpr std::string_view mesh_node_prefix{"mesh-node\0", 10};

    enum class counter_t
    {
        none,
        owner,
        id
    };

    enum class peer_watch_t
    {
        none,
        owner_lease,
        mesh_node,
        owner_lease_scan
    };

    using peer_decoders_t = store_observation_peer_decoders_t;

    struct listener_t
    {
        std::function<void (const store_time_t &)> answered;
        std::function<void ()> went_back;
    };

    // What was known when a request started.
    class asked_t
    {
        friend class store_observation_t;
        std::shared_ptr<known_store_t> store;
        counter_t counter = counter_t::none;
        std::int64_t before = 0;
        std::shared_ptr<peer_owner_observer_t> peer_observer;
        std::optional<owner_lease_read_order_t::read_identity_t> read_identity;
        std::string scan_prefix;
        peer_watch_t peer_watch = peer_watch_t::none;
    };

    explicit store_observation_t (counter_t (*classify) (const store_key_t &),
                                  peer_decoders_t decoders = {});

    // The listener runs on the thread of the answer, outside the mutex. Empty removes it.
    void listen (std::shared_ptr<const listener_t> listener);

    // Optional observer for peer owner lease and MeshNode descriptor observations (§4.1).
    void observe_peer_owners (std::shared_ptr<peer_owner_observer_t> observer);
    std::shared_ptr<peer_owner_observer_t> peer_owner_observer () const;

    void identified (const store_id_t &store_id);
    void forget ();
    bool left (const store_id_t &store_id) const;

    asked_t started () const;
    asked_t read_started (const store_key_t &key) const;
    asked_t scan_started (const store_scan_request_t &request);

    // Single owner for multi-page scan read_identity propagation (owner-lease\0 and mesh-node\0).
    // Returns nullopt when a continuation cursor has no known first-page provenance.
    std::optional<owner_lease_read_order_t::read_identity_t>
    capture_scan_identity (std::string_view prefix,
                           const std::optional<std::string> &cursor,
                           const std::shared_ptr<peer_owner_observer_t> &observer);
    void remember_scan_cursor (std::string_view prefix,
                               const std::string &cursor,
                               owner_lease_read_order_t::read_identity_t read_identity);
    void forget_scan_cursor (std::string_view prefix, const std::string &cursor);

    void answered (const asked_t &asked, const store_key_t &key, const store_read_result_t &answer);
    void answered (const asked_t &asked,
                   const store_write_request_t &request,
                   const store_write_result_t &answer);
    void answered (const asked_t &asked, const store_scan_result_t &answer);

  private:
    struct known_store_t
    {
        explicit known_store_t (const store_id_t &id) : id (id) {}

        std::int64_t last (counter_t counter, const std::string &key);
        void remember (counter_t counter, const std::string &key, std::int64_t value);

        const store_id_t id;
        std::mutex mutex;
        std::int64_t owner_counter = 0;
        // The front is the most recently used.
        std::list<std::pair<std::string, std::int64_t>> id_counters;
        std::unordered_map<std::string, decltype (id_counters)::iterator> by_key;
    };

    bool is_current (const asked_t &asked) const;
    void received (const asked_t &asked, std::chrono::system_clock::time_point store_now) const;
    void went_back (const asked_t &asked);
    void notify_owner_lease (const asked_t &asked,
                             const store_key_t &key,
                             const store_read_result_t &answer) const;
    void notify_mesh_node (const asked_t &asked, const store_read_result_t &answer) const;
    void notify_owner_lease_scan (const asked_t &asked, const store_scan_page_t &page) const;

    static std::string scan_cursor_key (std::string_view prefix, std::string_view cursor);

    counter_t (*const _classify) (const store_key_t &);
    const peer_decoders_t _decoders;
    mutable std::mutex _mutex;
    std::shared_ptr<known_store_t> _current;
    std::shared_ptr<const listener_t> _listener;
    std::shared_ptr<peer_owner_observer_t> _peer_observer;
    std::mutex _scan_cursors_mutex;
    std::list<std::pair<std::string, owner_lease_read_order_t::read_identity_t>> _scan_cursor_order;
    std::unordered_map<std::string, decltype (_scan_cursor_order)::iterator> _scan_cursors_by_key;
};

} // namespace zlink::framework::runtime
