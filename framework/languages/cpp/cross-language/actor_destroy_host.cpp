/* SPDX-License-Identifier: Elastic-2.0 */

#include "../tests/support/locked_value.hpp"
#include "../tests/support/provider_location_repository_test_access.hpp"
#include "actor_destroy_host.hpp"
#include "location_store_observation.hpp"

#include <zlink/framework.hpp>
#include <zlink/json.hpp>
#ifdef ZLINK_CROSS_LANG_WITH_ETCD
#include <zlink/locations/etcd.hpp>
#endif
#include <zlink/locations/redis.hpp>

#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_store_write.hpp"
#include "runtime/locations/provider_location_repository.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <thread>
#include <system_error>
#include <typeinfo>

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

namespace actor_destroy
{
struct probe_request_t
{
    static constexpr auto packet_name = "ActorDestroyProbe";
    std::string label;
};
}

template <> struct zlink::json::dto_traits<actor_destroy::probe_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("label", &actor_destroy::probe_request_t::label)};
};

namespace actor_destroy
{
namespace fw = zlink::framework;
namespace runtime = fw::runtime;
using namespace std::chrono_literals;

namespace
{
constexpr auto actor_type = "cross-lang-actor-destroy-type";
constexpr auto request_timeout = 5s;

std::string sanitize (std::string_view value)
{
    std::string escaped;
    for (const auto ch : value) {
        switch (ch) {
            case '%':
                escaped += "%25";
                break;
            case '|':
                escaped += "%7C";
                break;
            case '\r':
                escaped += "%0D";
                break;
            case '\n':
                escaped += "%0A";
                break;
            default:
                escaped += ch;
                break;
        }
    }
    return escaped;
}

void append_key_name (std::string &names, std::string_view key)
{
    if (!names.empty ())
        names += ',';
    for (const auto ch : key) {
        if (ch == '\0')
            names += "\\0";
        else
            names += ch;
    }
}

using time_point_t = std::chrono::system_clock::time_point;

class events_t
{
  public:
    events_t (std::string run, std::string path) :
        _run (std::move (run)), _path (std::move (path)), _output (_path, std::ios::app)
    {
        if (!_output)
            throw std::runtime_error ("cannot open Actor destroy events");
        _writer = std::jthread ([this] (std::stop_token stop) { write_pending (stop); });
    }

    void emit (std::string_view event,
               std::initializer_list<std::pair<std::string_view, std::string>> fields = {},
               time_point_t time = std::chrono::system_clock::now ())
    {
        std::string line =
          "actor-destroy|run=" + _run + "|event=" + std::string (event) + "|timeUs="
          + std::to_string (
            std::chrono::duration_cast<std::chrono::microseconds> (time.time_since_epoch ())
              .count ());
        for (const auto &[key, value] : fields)
            line += "|" + std::string (key) + "=" + sanitize (value);
        {
            const std::lock_guard lock (_mutex);
            _pending.push_back (std::move (line));
        }
        _available.notify_one ();
    }

  private:
    void write_pending (std::stop_token stop)
    {
        std::deque<std::string> batch;
        while (true) {
            {
                std::unique_lock lock (_mutex);
                if (!_available.wait (lock, stop, [this] { return !_pending.empty (); }))
                    return;
                batch.swap (_pending);
            }
            for (const auto &line : batch)
                _output << line << '\n';
            _output.flush ();
            if (!_output)
                std::cerr << "cannot write Actor destroy events: " << _path << '\n';
            batch.clear ();
        }
    }

    std::string _run;
    std::string _path;
    std::ofstream _output;
    std::mutex _mutex;
    std::condition_variable_any _available;
    std::deque<std::string> _pending;
    // The writer joins before the queue is destroyed and drains it on stop.
    std::jthread _writer;
};

const char *name_of (fw::framework_error_kind_t kind)
{
    switch (kind) {
        case fw::framework_error_kind_t::invalid_operation:
            return "InvalidOperation";
        case fw::framework_error_kind_t::unavailable:
            return "Unavailable";
        case fw::framework_error_kind_t::not_found:
            return "NotFound";
        case fw::framework_error_kind_t::deadline_exceeded:
            return "deadline";
        default:
            return "error";
    }
}

constexpr int initial_placement_weight (bool owner)
{
    return owner ? 100 : 0;
}

class injected_closing_cas_failure_t final : public fw::framework_exception_t
{
  public:
    injected_closing_cas_failure_t () :
        fw::framework_exception_t (fw::framework_error_kind_t::data_lost,
                                   "injected Closing CAS failure")
    {
    }
};

class submission_hold_t
{
  public:
    void arm ()
    {
        const std::lock_guard lock (_mutex);
        if (_stopped || _signal)
            throw std::logic_error ("cannot arm the provider hold");
        _signal.emplace ();
        _observed = false;
    }

    std::optional<fw::task_t<void>> pending (events_t &events, const char *held_event)
    {
        const std::lock_guard lock (_mutex);
        if (!_signal)
            return std::nullopt;
        if (!_observed) {
            events.emit (held_event);
            _observed = true;
        }
        return _signal->task ();
    }

    void release (events_t &events, const char *event, fw::result_t<void> result)
    {
        std::unique_lock lock (_mutex);
        if (!_signal)
            throw std::logic_error ("no provider hold is armed");
        events.emit (event);
        auto signal = std::move (*_signal);
        _signal.reset ();
        lock.unlock ();
        signal.complete (std::move (result));
    }

    void stop (const fw::result_t<void> &failure)
    {
        std::unique_lock lock (_mutex);
        _stopped = true;
        if (!_signal)
            return;
        auto signal = std::move (*_signal);
        _signal.reset ();
        lock.unlock ();
        signal.complete (failure);
    }

  private:
    std::mutex _mutex;
    std::optional<fw::task_completion_source_t<void>> _signal;
    bool _observed = false;
    bool _stopped = false;
};

struct release_evidence_t
{
    std::string version;
    bool invalid_lease = false;
    bool descriptor_condition = false;
    std::string capacity_key;
    bool single_capacity_mutation = false;
    bool membership_removed = false;
    std::int64_t capacity_delta = 0;
    bool isolation_condition = false;
    std::string other_conditions;

    void emit (events_t &events, const fw::store_write_applied_t &applied) const
    {
        const bool capacity_condition =
          single_capacity_mutation && capacity_delta < 0
          && std::ranges::any_of (applied.put_versions,
                                  [&] (const auto &put) { return put.key.value == capacity_key; });
        const auto boolean = [] (bool value) { return value ? "true" : "false"; };
        events.emit ("releaseCommitted",
                     {{"version", version},
                      {"invalidLease", boolean (invalid_lease)},
                      {"descriptorCondition", boolean (descriptor_condition)},
                      {"capacityCondition", boolean (capacity_condition)},
                      {"membershipRemoved", boolean (membership_removed)},
                      {"capacityDelta", std::to_string (capacity_delta)},
                      {"isolationCondition", boolean (isolation_condition)},
                      {"otherConditions", other_conditions}},
                     std::chrono::system_clock::now ());
    }
};

class store_t final : public fw::location_store_t
{
  public:
    enum class lease_kind_t
    {
        valid,
        expired,
        replaced,
        missing
    };

    store_t (std::shared_ptr<fw::location_store_t> backend,
             const std::string &actor,
             bool owner,
             std::string scenario,
             events_t &events) :
        backend (std::move (backend)),
        repository (*this->backend),
        actor_key (runtime::actor_authority_key (actor)),
        owner (owner),
        scenario (std::move (scenario)),
        events (events),
        key (runtime::provider_location_repository_test_access_t::key_authority (actor_key.value))
    {
    }

    fw::authority_read_result_t authority ()
    {
        return repository.read_authority_core (actor_key).result ().value ();
    }

    void remember_original (const fw::actor_ref_t &actor)
    {
        auto observed = authority ();
        const auto *row = std::get_if<fw::authority_snapshot_t> (&observed);
        if (!row || row->object_generation != actor.object_generation ())
            throw std::runtime_error ("could not observe the original Actor authority");
        original.store (std::make_shared<const fw::authority_snapshot_t> (*row));
    }

    std::shared_ptr<const fw::authority_snapshot_t> original_authority () const
    {
        auto row = original.load ();
        if (!row)
            throw std::logic_error ("original Actor authority was not observed");
        return row;
    }

    bool is_owner () const { return owner; }

    // Called before the Destroy whose release start scenario f observes.
    void expect_release () { release_watch.store (release_watch_t::armed); }

    // Stage commands submit no other observed read of the original authority while this is set.
    void start_create () { creating.store (true); }

    void finish_create () { creating.store (false); }

    void factory_started (const fw::actor_ref_t &actor)
    {
        const auto previous = original.load ();
        if (!owner && creating.load () && previous
            && actor.object_generation () > previous->object_generation)
            events.emit ("newFactoryStarted");
    }

    void arm_delete () { delete_hold.arm (); }

    void resume_delete ()
    {
        delete_hold.release (events, "ownerDeleteResumed", fw::result_t<void>::success ());
    }

    void arm_cas () { cas_hold.arm (); }

    void fail_cas ()
    {
        cas_hold.release (events, "closingCasFailed",
                          fw::detail::result_access_t::failure<void> (
                            std::make_exception_ptr (injected_closing_cas_failure_t ())));
    }

    void stop_holding ()
    {
        const auto failure = fw::result_t<void>::failure (
          fw::framework_error_kind_t::shutting_down, "Actor destroy host stopped holding writes");
        cas_hold.stop (failure);
        delete_hold.stop (failure);
    }

    static lease_kind_t lease_kind (const fw::owner_lease_read_result_t &read,
                                    const fw::location_owner_token_t &token)
    {
        if (const auto *lease = std::get_if<fw::owner_lease_found_t> (&read)) {
            if (lease->token.lease_generation != token.lease_generation)
                return lease_kind_t::replaced;
            return lease->lease_expires_at > lease->store_now ? lease_kind_t::valid
                                                              : lease_kind_t::expired;
        }
        return lease_kind_t::missing;
    }

    static const char *lease_kind_name (lease_kind_t kind)
    {
        switch (kind) {
            case lease_kind_t::valid:
                return "valid";
            case lease_kind_t::expired:
                return "expired";
            case lease_kind_t::replaced:
                return "replaced";
            case lease_kind_t::missing:
                return "missing";
        }
        return "missing";
    }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t requested) override
    {
        const bool actor_read = !owner && requested.value == key.value;
        if (actor_read)
            observe_release_start ();
        const bool release_read = actor_read && release_watch.load () == release_watch_t::armed;
        const bool create_read = actor_read && creating.load () && !create_observed_closing.load ();
        const bool destroy_read = actor_read && scenario == "f" && !valid_closing.load ();
        const auto previous =
          create_read || destroy_read || release_read ? original.load () : nullptr;
        auto result = co_await backend->read (std::move (requested));
        if (previous && std::holds_alternative<fw::store_found_t> (result)) {
            cross_language::location_store_observation_t exact (key, result);
            runtime::provider_location_repository_t codec (exact);
            const auto observed = co_await codec.read_authority_core (actor_key);
            const auto *row = std::get_if<fw::authority_snapshot_t> (&observed);
            const auto payload =
              row ? runtime::decode_direct_actor_authority_payload (row->payload) : std::nullopt;
            if (is_original_closing (row, payload, previous.get ())) {
                if (release_read)
                    release_watch.store (release_watch_t::closing_read);
                if (create_read && !create_observed_closing.exchange (true))
                    events.emit ("createObservedClosing");
                if (destroy_read) {
                    const auto lease =
                      co_await repository.read_owner_lease (previous->owner.owner_id);
                    if (lease_kind (lease, previous->owner) == lease_kind_t::valid
                        && !valid_closing.exchange (true))
                        events.emit ("callerObservedClosingWithValidLease");
                }
            }
        }
        co_return result;
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return backend->scan (std::move (request));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        bool authority_put = false;
        bool authority_delete = false;
        bool lease_put = false;
        bool lease_delete = false;
        const auto captured_owner = original.load ();
        const auto lease_key =
          captured_owner ? owner_lease_key (captured_owner->owner).value : std::string{};
        const bool observe_lease = owner;
        for (const auto &mutation : request.mutations) {
            if (const auto *put = std::get_if<fw::store_put_t> (&mutation)) {
                authority_put |= put->key.value == key.value;
                lease_put |= observe_lease && captured_owner && put->key.value == lease_key;
            } else if (const auto *remove = std::get_if<fw::store_delete_t> (&mutation)) {
                authority_delete |= remove->key.value == key.value;
            }
        }
        if (observe_lease) {
            std::lock_guard lock (lease_mutex);
            lease_delete =
              blocked_lease && std::ranges::any_of (request.mutations, [&] (const auto &item) {
                  const auto *remove = std::get_if<fw::store_delete_t> (&item);
                  return remove && remove->key.value == blocked_lease->value;
              });
        }

        const auto candidate = authority_put ? co_await inspect_put (request) : std::nullopt;
        const auto payload = candidate
                               ? runtime::decode_direct_actor_authority_payload (candidate->payload)
                               : std::nullopt;
        const auto previous = authority_put || authority_delete ? original.load () : nullptr;
        const bool closing =
          owner
          && is_original_closing (candidate ? &*candidate : nullptr, payload, previous.get ());
        const bool owner_delete = owner && authority_delete && deletes_original_closing (request);
        if (closing) {
            if (auto pending = cas_hold.pending (events, "closingCasHeld"))
                co_await *pending;
        }
        if (owner_delete) {
            if (auto pending = delete_hold.pending (events, "ownerDeleteHeld"))
                co_await *pending;
        }

        if (authority_delete && !owner)
            observe_release_start ();
        std::optional<release_evidence_t> release;
        if (authority_delete && previous && !owner)
            release = co_await inspect_release (request, *previous);
        if (release && release->invalid_lease && scenario == "f"
            && !invalid_closing.exchange (true))
            events.emit ("callerObservedClosingForRelease");

        auto result = lease_put ? co_await write_lease (std::move (request))
                                : co_await backend->write (std::move (request));
        if (const auto *applied = std::get_if<fw::store_write_applied_t> (&result)) {
            if (lease_delete)
                // etcd clock.mjs ticks every 50 ms so storeNow can lag behind wall clock;
                // match destroyReturned, callerObservedClosingForRelease, and releaseCommitted.
                events.emit ("ownerLeaseEnded");
            if (authority_put || authority_delete)
                events.emit ("authorityWritten", {}, applied->store_now);
            if (owner_delete)
                events.emit ("ownerDeleteCommitted", {}, applied->store_now);
            if (release)
                release->emit (events, *applied);
            if (closing) {
                const auto version =
                  std::ranges::find_if (applied->put_versions, [&] (const auto &put) {
                      return put.key.value == key.value;
                  });
                if (version == applied->put_versions.end ())
                    throw std::logic_error ("Closing write did not return the authority version");
                closing_version.store (
                  std::make_shared<const fw::store_version_t> (version->version));
                events.emit ("closingCommitted", {}, applied->store_now);
            }
            if (!owner && previous && candidate
                && candidate->object_generation > previous->object_generation && payload
                && payload->state == runtime::actor_authority_state_t::ready
                && !payload->has_relocation_state)
                events.emit ("newReadyCommitted", {}, applied->store_now);
        }
        co_return result;
    }

    void end_lease ()
    {
        if (!owner || scenario != "f")
            throw std::logic_error ("end-lease requires the owner in scenario f");
        const auto token = original_authority ()->owner;
        {
            std::unique_lock lock (lease_mutex);
            blocked_lease = owner_lease_key (token);
            lease_drained.wait (lock, [&] { return lease_writes == 0; });
        }
        runtime::provider_location_repository_t observed_repository (*this);
        const auto released = observed_repository.release_owner_lease (token).result ().value ();
        if (!std::holds_alternative<fw::owner_lease_released_t> (released))
            throw std::runtime_error ("could not end the original owner lease");
    }

    std::shared_ptr<fw::location_store_t> backend;
    runtime::provider_location_repository_t repository;
    fw::authority_key_t actor_key;
    static fw::store_key_t owner_lease_key (const fw::location_owner_token_t &token)
    {
        cross_language::location_store_observation_t observer;
        runtime::provider_location_repository_t codecs (observer);
        codecs.read_owner_lease (token.owner_id).result ().value ();
        return std::move (observer.observed_key);
    }

  private:
    enum class release_watch_t
    {
        idle,
        armed,
        closing_read
    };

    // A release first reads the authority again or submits the batch that deletes it. After
    // Destroy has read the original Closing, its next request for that key starts the release.
    void observe_release_start ()
    {
        auto expected = release_watch_t::closing_read;
        if (release_watch.compare_exchange_strong (expected, release_watch_t::idle))
            events.emit ("releaseStarted");
    }

    // The condition that holds exactly while the key keeps the state in read.
    static bool requires_state (const fw::store_condition_t &condition,
                                const fw::store_key_t &expected_key,
                                const fw::store_read_result_t &read)
    {
        if (const auto *found = std::get_if<fw::store_found_t> (&read)) {
            const auto *exact = std::get_if<fw::store_version_condition_t> (&condition);
            return exact && exact->key.value == expected_key.value
                   && exact->expected.value == found->value.version.value;
        }
        const auto *missing = std::get_if<fw::store_missing_condition_t> (&condition);
        return missing && missing->key.value == expected_key.value;
    }

    bool deletes_original_closing (const fw::store_write_request_t &request) const
    {
        const auto closing = closing_version.load ();
        return closing && std::ranges::any_of (request.conditions, [&] (const auto &condition) {
                   const auto *exact = std::get_if<fw::store_version_condition_t> (&condition);
                   return exact && exact->key.value == key.value
                          && exact->expected.value == closing->value;
               });
    }

    static bool
    is_original_closing (const fw::authority_snapshot_t *row,
                         const std::optional<runtime::actor_authority_payload_t> &payload,
                         const fw::authority_snapshot_t *previous)
    {
        // The direct payload decoder checks that Closing carries the Destroy operation.
        return previous && row && row->object_generation == previous->object_generation && payload
               && payload->state == runtime::actor_authority_state_t::closing;
    }

    fw::task_t<fw::store_write_result_t> write_lease (fw::store_write_request_t request)
    {
        {
            std::lock_guard lock (lease_mutex);
            if (blocked_lease && std::ranges::any_of (request.mutations, [&] (const auto &item) {
                    const auto *put = std::get_if<fw::store_put_t> (&item);
                    return put && put->key.value == blocked_lease->value;
                }))
                throw std::logic_error (
                  "injected owner lease termination blocks renewal and reclaim");
            ++lease_writes;
        }
        struct pending_write_t
        {
            store_t &store;
            ~pending_write_t ()
            {
                std::lock_guard lock (store.lease_mutex);
                if (--store.lease_writes == 0)
                    store.lease_drained.notify_one ();
            }
        } pending{*this};
        co_return co_await backend->write (std::move (request));
    }

    fw::task_t<std::optional<fw::authority_snapshot_t>>
    inspect_put (const fw::store_write_request_t &request)
    {
        cross_language::location_store_observation_t observed (nullptr, &request);
        runtime::provider_location_repository_t codecs (observed);
        const auto result = co_await codecs.read_authority_core (actor_key);
        if (const auto *row = std::get_if<fw::authority_snapshot_t> (&result))
            co_return *row;
        co_return std::nullopt;
    }

    fw::task_t<std::optional<release_evidence_t>>
    inspect_release (const fw::store_write_request_t &request,
                     const fw::authority_snapshot_t &previous)
    {
        const auto lease_key = owner_lease_key (previous.owner);
        const auto &target = previous.allocation.target;
        const auto rid_hex =
          zlink::routing_id_t::from (std::string (target.node_rid.value ())).to_hex ();
        const auto descriptor_key = runtime::provider_location_repository_t::key_mesh (
          target.mesh_name, zlink::routing_id_t::from (std::string (target.node_rid.value ())));
        const auto capacity_key = runtime::provider_location_repository_t::capacity_counter_key (
          runtime::provider_location_repository_t::capacity_prefix (target.mesh_name, rid_hex),
          "actors", "active");
        const auto isolation_key =
          runtime::provider_location_repository_test_access_t::isolation_key (key);

        const auto current = co_await backend->read (key);
        cross_language::location_store_observation_t exact_authority (key, current);
        runtime::provider_location_repository_t authority_codec (exact_authority);
        const auto observed = co_await authority_codec.read_authority_core (actor_key);
        const auto *row = std::get_if<fw::authority_snapshot_t> (&observed);
        if (!row)
            co_return std::nullopt;
        const auto payload = runtime::decode_direct_actor_authority_payload (row->payload);
        if (!is_original_closing (row, payload, &previous))
            co_return std::nullopt;
        const auto lease_read = co_await backend->read (lease_key);
        cross_language::location_store_observation_t exact_lease (lease_key, lease_read);
        runtime::provider_location_repository_t lease_codec (exact_lease);
        const auto lease = co_await lease_codec.read_owner_lease (previous.owner.owner_id);
        const auto descriptor = co_await backend->read (descriptor_key);
        const fw::store_read_result_t no_marker = fw::store_missing_t{};

        // A StoreVersion is never reused, so an applied batch required the state read here.
        std::string version;
        bool lease_condition = false;
        bool descriptor_condition = false;
        bool isolation_condition = false;
        std::string other_conditions;
        for (const auto &condition : request.conditions) {
            if (requires_state (condition, key, current))
                version = row->store_version;
            else if (requires_state (condition, lease_key, lease_read))
                lease_condition = true;
            else if (requires_state (condition, descriptor_key, descriptor))
                descriptor_condition = true;
            else if (requires_state (condition, isolation_key, no_marker))
                isolation_condition = true;
            else
                runtime::for_each_condition_key (condition, [&] (const fw::store_key_t &item) {
                    append_key_name (other_conditions, item.value);
                });
        }

        // Location Store §4.1: Add itself checks the counter, and no condition gates it.
        std::int64_t delta = 0;
        std::size_t capacity_mutations = 0;
        for (const auto &mutation : request.mutations) {
            if (std::visit ([&] (const auto &item) { return item.key.value == capacity_key; },
                            mutation))
                ++capacity_mutations;
            const auto *add = std::get_if<fw::store_add_t> (&mutation);
            if (add && add->key.value == capacity_key)
                delta += add->delta;
        }
        // Entry membership is encoded in the Actor authority row itself.
        const bool membership_removed =
          version == row->store_version
          && payload->current_spot_kind == runtime::actor_authority_spot_kind_t::entry;
        co_return release_evidence_t{.version = std::move (version),
                                     .invalid_lease =
                                       lease_condition
                                       && lease_kind (lease, previous.owner) != lease_kind_t::valid,
                                     .descriptor_condition = descriptor_condition,
                                     .capacity_key = std::move (capacity_key),
                                     .single_capacity_mutation = capacity_mutations == 1,
                                     .membership_removed = membership_removed,
                                     .capacity_delta = delta,
                                     .isolation_condition = isolation_condition,
                                     .other_conditions = std::move (other_conditions)};
    }

    bool owner;
    std::string scenario;
    events_t &events;
    fw::store_key_t key;
    std::atomic_bool valid_closing{false}, invalid_closing{false};
    std::atomic<release_watch_t> release_watch{release_watch_t::idle};
    fw::test::locked_value_t<std::shared_ptr<const fw::authority_snapshot_t>> original;
    fw::test::locked_value_t<std::shared_ptr<const fw::store_version_t>> closing_version;
    std::atomic_bool creating{false}, create_observed_closing{false};
    submission_hold_t cas_hold, delete_hold;
    std::mutex lease_mutex;
    std::condition_variable lease_drained;
    std::optional<fw::store_key_t> blocked_lease;
    std::size_t lease_writes = 0;
};

class actor_t final : public fw::actor_t
{
  public:
    actor_t (fw::actor_context_t context, std::shared_ptr<events_t> events) :
        _context (std::move (context)), _events (std::move (events))
    {
    }
    ~actor_t () override { _events->emit ("cleanup"); }
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }
    events_t &events () { return *_events; }

  private:
    fw::actor_context_t _context;
    std::shared_ptr<events_t> _events;
};

class factory_t final : public fw::actor_factory_t<actor_t>
{
  public:
    factory_t (std::shared_ptr<store_t> store, std::shared_ptr<events_t> events) :
        _store (std::move (store)), _events (std::move (events))
    {
    }

    fw::task_t<std::shared_ptr<actor_t>> create (fw::actor_context_t context,
                                                 std::stop_token) override
    {
        _store->factory_started (context.actor_ref ());
        co_return std::make_shared<actor_t> (std::move (context), _events);
    }

  private:
    std::shared_ptr<store_t> _store;
    std::shared_ptr<events_t> _events;
};

class entry_t final : public fw::entry_spot_t<actor_t>
{
  public:
    explicit entry_t (fw::entry_spot_context_t context) : _context (std::move (context)) {}
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }

    void configure () override { _context.handlers ().add_actor_request<&entry_t::probe> (); }

    fw::task_t<void> on_actor_joined (actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (actor_t &) override { co_return; }

    std::string probe (actor_t &actor, fw::message_context_t &, const probe_request_t &request)
    {
        const auto &label = request.label;
        actor.events ().emit ("probeHandled", {{"label", label}});
        return std::to_string (actor.context ().actor_ref ().object_generation ());
    }

  private:
    fw::entry_spot_context_t _context;
};

const char *destroy_event (const std::string &label)
{
    if (label == "duplicate")
        return "ownerDuplicateReturned";
    if (label == "fail")
        return "failedDestroyReturned";
    return "destroyReturned";
}

class worker_t final : public fw::hosted_service_t
{
  public:
    worker_t (std::map<std::string, std::string> args,
              std::shared_ptr<store_t> store,
              std::shared_ptr<events_t> events) :
        _args (std::move (args)), _store (std::move (store)), _events (std::move (events))
    {
    }

    fw::task_t<void> start (fw::service_provider_t &services) override
    {
        _worker = std::jthread ([this, &services] (std::stop_token stop) {
            try {
                run (services, stop);
            }
            catch (const std::exception &error) {
                if (const auto *store_error = dynamic_cast<const std::system_error *> (&error)) {
                    _events->emit ("error",
                                   {{"message", error.what ()},
                                    {"errorClass", typeid (error).name ()},
                                    {"errorCode", std::to_string (store_error->code ().value ())},
                                    {"errorCategory", store_error->code ().category ().name ()}});
                } else {
                    _events->emit ("error", {{"message", error.what ()},
                                             {"errorClass", typeid (error).name ()}});
                }
                _store->stop_holding ();
            }
        });
        co_return;
    }

    void stop () noexcept override
    {
        _worker.request_stop ();
        _store->stop_holding ();
        if (_worker.joinable ())
            _worker.join ();
    }

  private:
    void run (fw::service_provider_t &services, std::stop_token stop)
    {
#ifdef _WIN32
        const auto pid = _getpid ();
#else
        const auto pid = getpid ();
#endif
        auto &manager = services.get_required<fw::actor_manager_t> ();
        auto &actors = services.get_required<fw::actor_client_t> ();
        const auto &mesh = _args.at ("mesh-name");
        const fw::actor_id_t actor (_args.at ("actor-id"));
        const auto &prefix = _args.at ("actor-destroy-control-prefix");
        const auto &run = _args.at ("actor-destroy-run-id");

        const auto rid = zlink::routing_id_t::from (_args.at ("node-rid"));
        auto &mesh_runtime = services.get_required<fw::route_mesh_runtime_t> ();
        wait_placement (stop, mesh, rid, initial_placement_weight (_store->is_owner ()));
        _events->emit ("hostReady", {{"pid", std::to_string (pid)}});
        std::ofstream (_args.at ("ready-file")) << "ready\n";

        std::string last;
        std::uint64_t sequence = 0;
        while (!stop.stop_requested ()) {
            collect_results ();
            std::this_thread::sleep_for (5ms);
            if (!std::filesystem::exists (_args.at ("start-file")))
                continue;
            std::ifstream input (prefix + ".command");
            std::string line, command_run, seq, verb, arg;
            if (!std::getline (input, line) || line == last)
                continue;
            last = line;
            std::istringstream fields (line);
            std::getline (fields, command_run, '\t');
            std::getline (fields, seq, '\t');
            std::getline (fields, verb, '\t');
            std::getline (fields, arg, '\t');
            if (command_run != run || seq != std::to_string (++sequence))
                throw std::runtime_error ("unexpected Actor destroy command sequence");

            if (verb == "placement") {
                const auto weight = std::stoi (arg);
                services.get_required<fw::route_mesh_runtime_options_t> ()
                  .mesh (mesh)
                  .placement_weight (weight);
                wait_placement (stop, mesh, rid, weight);
            } else if (verb == "peer-placement") {
                const auto weight = std::stoi (arg);
                const auto peer = zlink::routing_id_t::from (_args.at ("peer-rid")).to_hex ();
                auto &reader = services.get_required<runtime::live_location_reader_t> ();
                wait_until (
                  stop,
                  [&] {
                      const auto seen = reader.mesh_observation (mesh);
                      return seen && std::ranges::any_of (seen->sources, [&] (const auto &row) {
                                 return row.available () && row.descriptor.rid.to_hex () == peer
                                        && row.descriptor.placement_weight == weight;
                             });
                  },
                  "peer placement observation");
            } else if (verb == "peer") {
                const auto peer = zlink::routing_id_t::from (_args.at ("peer-rid"));
                wait_until (
                  stop,
                  [&] {
                      const auto snapshot = mesh_runtime.snapshot (mesh);
                      return std::ranges::any_of (snapshot->peers, [&] (const auto &row) {
                          return row.node_rid.to_hex () == peer.to_hex ()
                                 && row.state == fw::peer_state_t::ready;
                      });
                  },
                  "peer admission");
            } else if (verb == "create") {
                const auto result =
                  manager.create (actor, actor_type).in_mesh (mesh).async ().result ().value ();
                const auto *created = std::get_if<fw::actor_create_created_t> (&result);
                if (!created
                    || created->actor.node_rid ().value ()
                         != runtime::actor_authority_node_rid (rid).value ())
                    throw std::runtime_error (
                      "initial Create did not create an Actor on the local node");
                remember_original (created->actor);
                probe (actors, actor, "initial", created->actor.object_generation ());
                _events->emit ("created",
                               {{"generation", std::to_string (_old->object_generation ())}});
            } else if (verb == "find") {
                const auto value = manager.find (actor).result ().value ();
                if (value && !_old)
                    remember_original (*value);
                _events->emit (
                  "found",
                  {{"label", arg},
                   {"generation", value ? std::to_string (value->object_generation ()) : "none"}});
            } else if (verb == "authority") {
                authority (arg);
            } else if (verb == "hold-delete") {
                _store->arm_delete ();
            } else if (verb == "resume-delete") {
                _store->resume_delete ();
            } else if (verb == "hold-cas") {
                _store->arm_cas ();
            } else if (verb == "fail-cas") {
                _store->fail_cas ();
            } else if (verb == "destroy") {
                if (arg != "remote" && arg != "duplicate" && arg != "stale" && arg != "fail"
                    && arg != "retry" && arg != "admission")
                    throw std::logic_error ("unknown destroy label " + arg);
                if (_destroy.contains (arg))
                    throw std::logic_error ("Destroy label already started: " + arg);
                if (arg == "retry" && _args.at ("actor-destroy-scenario") == "f")
                    _store->expect_release ();
                const auto started = std::chrono::system_clock::now ();
                auto &task = _destroy.emplace (arg, manager.destroy (_old.value ())).first->second;
                // Recorded where the task completes, so this host's events keep their real order.
                fw::detail::observe_task_terminal (
                  task, [events = _events, label = arg] (const fw::result_t<bool> &result) {
                      record_destroy (*events, label, result);
                  });
                if (arg == "admission")
                    _events->emit ("destroyDeadline", {}, started + request_timeout);
            } else if (verb == "get-or-create") {
                if (_create)
                    throw std::logic_error ("GetOrCreate already in progress");
                auto call = manager.get_or_create (actor, actor_type);
                call.in_mesh (mesh);
                _store->start_create ();
                _create = call.async ();
            } else if (verb == "pending-create") {
                _events->emit ("createPending",
                               {{"value", _create && !_create->await_ready () ? "true" : "false"}});
            } else if (verb == "probe") {
                probe (actors, actor, arg);
            } else if (verb == "lease") {
                _events->emit (
                  "lease", {{"label", arg}, {"kind", store_t::lease_kind_name (read_lease ())}});
            } else if (verb == "wait-lease-expired") {
                wait_until (
                  stop, [&] { return read_lease () == store_t::lease_kind_t::expired; },
                  "original owner lease expiration");
                _events->emit ("ownerLeaseExpired");
            } else if (verb == "end-lease") {
                _store->end_lease ();
            } else if (verb == "allow-admission") {
                if (_store->is_owner () || _args.at ("actor-destroy-scenario") != "admissionCheck")
                    throw std::logic_error ("allow-admission requires the admissionCheck caller");
                std::ofstream admission (prefix + ".admission");
                admission << run;
                admission.close ();
                if (!admission)
                    throw std::runtime_error ("could not write Actor destroy admission file");
            } else if (verb == "finish") {
                if (_create || std::ranges::any_of (_destroy, [] (const auto &item) {
                        return !item.second.await_ready ();
                    }))
                    throw std::runtime_error ("Actor destroy API still pending at finish");
            } else {
                throw std::runtime_error ("unexpected Actor destroy command " + verb);
            }
            _events->emit ("ack", {{"seq", seq}});
        }
    }

    template <typename Predicate>
    void wait_until (std::stop_token stop, Predicate predicate, const char *description)
    {
        const auto deadline = std::chrono::steady_clock::now () + 60s;
        while (!stop.stop_requested () && std::chrono::steady_clock::now () < deadline) {
            if (predicate ())
                return;
            std::this_thread::sleep_for (20ms);
        }
        throw std::runtime_error (std::string ("could not observe ") + description);
    }

    void wait_placement (std::stop_token stop,
                         const std::string &mesh,
                         const zlink::routing_id_t &rid,
                         int weight)
    {
        const auto local = rid.to_hex ();
        wait_until (
          stop,
          [&] {
              const auto rows = _store->repository.list_mesh_nodes (mesh).result ().value ();
              return std::ranges::any_of (rows.items, [&] (const auto &row) {
                  return row.rid.to_hex () == local && row.entry_spot_id
                         && row.placement_weight == weight
                         && row.state == fw::framework_runtime_state_t::serving;
              });
          },
          "Entry Spot and placement publication");
    }

    void authority (const std::string &label)
    {
        const auto observed = _store->authority ();
        if (const auto *row = std::get_if<fw::authority_snapshot_t> (&observed)) {
            const auto payload =
              runtime::decode_direct_actor_authority_payload (row->payload).value ();
            const auto canonical =
              runtime::decode_canonical_authority_payload (row->payload).value ();
            if (row->allocation.state != fw::placement_allocation_state_t::active
                || row->allocation.object_kind != fw::placement_object_kind_t::actor
                || row->allocation.stable_type != payload.stable_type || row->pending_creation
                || row->aggregate || payload.has_relocation_state
                || row->allocation.target.node_rid.value () != payload.node_rid.value ()
                || row->allocation.target.node_lifecycle_generation != payload.node_generation
                || row->owner.owner_id != payload.owner_id
                || static_cast<std::uint64_t> (row->owner.lease_generation)
                     != payload.owner_lease_generation)
                throw std::runtime_error ("Actor authority allocation and payload disagree");
            _events->emit (
              "authority",
              {{"label", label},
               {"read", "Found"},
               {"version", row->store_version},
               {"generation", std::to_string (row->object_generation)},
               {"state", std::to_string (static_cast<int> (payload.state))},
               {"operationKind", std::to_string (std::to_integer<int> (canonical.body.front ()))},
               {"owner", std::string (payload.node_rid.value ())},
               {"ownerId", row->owner.owner_id},
               {"ownerGeneration", std::to_string (row->authority_owner_generation)},
               {"leaseGeneration", std::to_string (row->owner.lease_generation)},
               {"nodeGeneration", std::to_string (payload.node_generation)},
               {"actorId", payload.actor_id},
               {"actorType", payload.stable_type},
               {"spot", payload.current_spot_id},
               {"spotKind", payload.current_spot_kind == runtime::actor_authority_spot_kind_t::entry
                              ? "entry"
                              : "user"}});
        } else {
            _events->emit ("authority", {{"label", label}, {"read", "Missing"}});
        }
    }

    void probe (fw::actor_client_t &actors,
                const fw::actor_id_t &actor,
                const std::string &label,
                std::optional<std::uint64_t> expected_generation = std::nullopt)
    {
        const auto result =
          actors.request (actor, probe_request_t{label}).async<std::string> ().result ();
        if (expected_generation && result.value () != std::to_string (*expected_generation))
            throw std::runtime_error ("initial probe returned a different Actor generation");
        if (!result && !result.error ())
            (void) result.value ();
        if (result)
            _events->emit ("probeReturned",
                           {{"label", label}, {"kind", "return"}, {"generation", result.value ()}});
        else
            _events->emit ("probeReturned", {{"label", label},
                                             {"kind", name_of (result.error_kind ())},
                                             {"message", result.error ()->what ()}});
    }

    void remember_original (const fw::actor_ref_t &actor)
    {
        _store->remember_original (actor);
        _old = actor;
        (void) read_lease ();
    }

    store_t::lease_kind_t read_lease ()
    {
        const auto token = _store->original_authority ()->owner;
        const auto key = store_t::owner_lease_key (token);
        const auto read = _store->backend->read (key).result ().value ();
        if (const auto *missing = std::get_if<fw::store_missing_t> (&read))
            return _original_expiry && missing->store_now >= *_original_expiry
                     ? store_t::lease_kind_t::expired
                     : store_t::lease_kind_t::missing;

        cross_language::location_store_observation_t exact (key, read);
        runtime::provider_location_repository_t codec (exact);
        const auto lease = codec.read_owner_lease (token.owner_id).result ().value ();
        const auto kind = store_t::lease_kind (lease, token);
        if (kind == store_t::lease_kind_t::valid || kind == store_t::lease_kind_t::expired)
            _original_expiry = std::get<fw::owner_lease_found_t> (lease).lease_expires_at;
        return kind;
    }

    static void
    record_destroy (events_t &events, const std::string &label, const fw::result_t<bool> &result)
    {
        try {
            events.emit (destroy_event (label),
                         {{"label", label}, {"kind", result.value () ? "true" : "false"}});
        }
        catch (const injected_closing_cas_failure_t &error) {
            events.emit (destroy_event (label), {{"label", label},
                                                 {"kind", "error"},
                                                 {"reason", "injectedClosingCasFailure"},
                                                 {"message", error.what ()},
                                                 {"errorClass", typeid (error).name ()}});
        }
        catch (const fw::framework_exception_t &error) {
            events.emit (destroy_event (label), {{"label", label},
                                                 {"kind", name_of (error.kind ())},
                                                 {"errorKind", name_of (error.kind ())},
                                                 {"message", error.what ()},
                                                 {"errorClass", typeid (error).name ()}});
        }
        catch (const std::system_error &error) {
            events.emit ("error", {{"message", error.what ()},
                                   {"errorClass", typeid (error).name ()},
                                   {"errorCode", std::to_string (error.code ().value ())},
                                   {"errorCategory", error.code ().category ().name ()}});
        }
        catch (const std::exception &error) {
            events.emit ("error",
                         {{"message", error.what ()}, {"errorClass", typeid (error).name ()}});
        }
    }

    void collect_results ()
    {
        if (_create && _create->await_ready ()) {
            _store->finish_create ();
            const auto result = _create->result ().value ();
            const auto *created = std::get_if<fw::actor_create_created_t> (&result);
            const auto &actor =
              created ? created->actor : std::get<fw::actor_create_existing_t> (result).actor;
            _events->emit ("getOrCreateReturned",
                           {{"kind", created ? "Created" : "Existing"},
                            {"generation", std::to_string (actor.object_generation ())}});
            _create.reset ();
        }
    }

    std::map<std::string, std::string> _args;
    std::shared_ptr<store_t> _store;
    std::shared_ptr<events_t> _events;
    std::optional<fw::actor_ref_t> _old;
    std::optional<time_point_t> _original_expiry;
    std::map<std::string, fw::task_t<bool>> _destroy;
    std::optional<fw::task_t<fw::actor_create_result_t>> _create;
    std::jthread _worker;
};
} // namespace

std::vector<std::string> parse_etcd_endpoints (std::string_view raw)
{
    std::vector<std::string> endpoints;
    std::size_t start = 0;
    while (start <= raw.size ()) {
        const auto comma = raw.find (',', start);
        auto part =
          raw.substr (start, comma == std::string_view::npos ? raw.size () - start : comma - start);
        while (!part.empty () && (part.front () == ' ' || part.front () == '\t'))
            part.remove_prefix (1);
        while (!part.empty () && (part.back () == ' ' || part.back () == '\t'))
            part.remove_suffix (1);
        if (!part.empty ())
            endpoints.emplace_back (part);
        if (comma == std::string_view::npos)
            break;
        start = comma + 1;
    }
    if (endpoints.empty ())
        throw std::invalid_argument ("--etcd-endpoints must contain at least one endpoint");
    return endpoints;
}

int run_host (int argc, char **argv, bool owner, const std::map<std::string, std::string> &args)
{
    const auto events =
      std::make_shared<events_t> (args.at ("actor-destroy-run-id"), args.at ("event-file"));
    const auto etcd_it = args.find ("etcd-endpoints");
    const bool use_etcd = etcd_it != args.end ();
    std::shared_ptr<fw::location_store_t> backend;
    std::string redis_endpoint;
    std::string redis_prefix;
    if (use_etcd) {
#ifdef ZLINK_CROSS_LANG_WITH_ETCD
        auto endpoints = parse_etcd_endpoints (etcd_it->second);
        const auto ns_it = args.find ("etcd-namespace");
        if (ns_it == args.end () || ns_it->second.empty ())
            throw std::invalid_argument (
              "--etcd-namespace is required when --etcd-endpoints is set");
        backend =
          std::make_shared<fw::etcd::etcd_location_store_t> (fw::etcd::etcd_location_options_t{
            .endpoints = std::move (endpoints), .key_namespace = ns_it->second});
#else
        throw std::runtime_error (
          "--etcd-endpoints requires building zlink_cpp_cross_language_host with "
          "-DVCPKG_MANIFEST_FEATURES=etcd -DZLINK_FRAMEWORK_CPP_WITH_ETCD=ON");
#endif
    } else {
        redis_prefix = args.at ("redis-key-prefix");
        redis_endpoint = args.at ("redis-endpoint");
        backend =
          std::make_shared<fw::redis::redis_location_store_t> (fw::redis::redis_location_options_t{
            .connection_string = redis_endpoint, .key_prefix = redis_prefix + ":location"});
    }
    const auto store = std::make_shared<store_t> (backend, args.at ("actor-id"), owner,
                                                  args.at ("actor-destroy-scenario"), *events);

    auto app = fw::app_t::create ();
    app.logging ().use_file (args.at ("event-file") + ".flow");
    app.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        options.add_location_store (store);
        if (!use_etcd) {
            options.add_relocation_store (std::make_shared<fw::redis::redis_relocation_store_t> (
              fw::redis::redis_relocation_options_t{.connection_string = redis_endpoint,
                                                    .key_prefix = redis_prefix + ":relocation"}));
        }
        auto mesh = options.add_route_mesh (args.at ("mesh-name"));
        mesh.listen (args.at ("bind-endpoint"))
          .set_advertise_host (args.at ("advertise-host"))
          .set_routing_id (zlink::routing_id_t::from (args.at ("node-rid")))
          .set_default_request_timeout (request_timeout)
          .set_placement_weight (initial_placement_weight (owner));
        mesh.channel_name (args.at ("mesh-name")).server ();
        mesh.objects ().server ();
        mesh.add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
            return std::make_shared<entry_t> (std::move (context));
        });
        mesh.add_actor_factory<actor_t, factory_t> (
          actor_type, std::make_shared<factory_t> (store, events),
          [] (auto &factory) { factory.disable_relocation (); });
    });
    app.add_hosted_service (std::make_unique<worker_t> (args, store, events));
    return app.run (argc, argv);
}
} // namespace actor_destroy
