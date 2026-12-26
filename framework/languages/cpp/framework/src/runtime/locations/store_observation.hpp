/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/store_time.hpp"

#include <zlink/framework/contracts/locations/stores.hpp>

#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace zlink::framework::runtime
{

// Reads the Store time and the issuing counters out of the provider's answers (Location Store §1).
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

    enum class counter_t
    {
        none,
        owner,
        id
    };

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
    };

    explicit store_observation_t (counter_t (*classify) (const store_key_t &));

    // The listener runs on the thread of the answer, outside the mutex. Empty removes it.
    void listen (std::shared_ptr<const listener_t> listener);

    void identified (const store_id_t &store_id);
    void forget ();
    bool left (const store_id_t &store_id) const;

    asked_t started () const;
    asked_t read_started (const store_key_t &key) const;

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

    counter_t (*const _classify) (const store_key_t &);
    mutable std::mutex _mutex;
    std::shared_ptr<known_store_t> _current;
    std::shared_ptr<const listener_t> _listener;
};

} // namespace zlink::framework::runtime
