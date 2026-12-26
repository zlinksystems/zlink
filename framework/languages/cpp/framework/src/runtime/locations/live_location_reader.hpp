/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/locations/options.hpp>
#include <runtime/locations/location_repository.hpp>
#include "runtime/execution/task_result.hpp"
#include <zlink/framework/contracts/locations/stores.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

namespace zlink::framework::runtime
{

/* Joins raw location rows with owner leases for every framework read path.
 * Store implementations stay policy-free and write APIs do not pass through
 * this read-only boundary. */
class live_location_reader_t final
{
  public:
    struct submission_gate_t
    {
        submission_gate_t (location_repository_t *store_,
                           std::chrono::system_clock::duration fencing_margin_) :
            store (store_), fencing_margin (fencing_margin_)
        {
        }

        std::mutex mutex;
        std::condition_variable idle;
        bool closing = false;
        std::size_t active_submissions = 0;
        location_repository_t *store = nullptr;
        std::chrono::system_clock::duration fencing_margin{};

        struct submission_guard_t
        {
            submission_gate_t &gate;

            ~submission_guard_t () noexcept
            {
                std::lock_guard lock (gate.mutex);
                --gate.active_submissions;
                if (gate.active_submissions == 0)
                    gate.idle.notify_all ();
            }
        };

        struct lease_t
        {
            location_repository_t *store = nullptr;
            std::chrono::system_clock::duration fencing_margin{};

            explicit operator bool () const noexcept { return store != nullptr; }
        };

        static bool is_cancelled (const location_store_cancellation_t &cancellation,
                                  const std::shared_ptr<const std::atomic_bool> &cancelled_flag)
        {
            return (cancelled_flag && cancelled_flag->load (std::memory_order_acquire))
                   || cancellation.stop_requested ();
        }

        lease_t begin_submission (const location_store_cancellation_t &cancellation,
                                  const std::shared_ptr<const std::atomic_bool> &cancelled_flag)
        {
            if (cancellation.refresh && !cancellation.token.stop_requested ())
                (*cancellation.refresh) ();
            std::lock_guard lock (mutex);
            if (closing || store == nullptr
                || (cancelled_flag && cancelled_flag->load (std::memory_order_acquire))
                || cancellation.token.stop_requested ()) {
                return {};
            }
            ++active_submissions;
            return {store, fencing_margin};
        }

        static task_t<authority_read_result_t>
        read_authority_async (std::shared_ptr<submission_gate_t> gate,
                              authority_key_t key,
                              location_store_cancellation_t cancellation = {},
                              std::shared_ptr<const std::atomic_bool> cancelled_flag = {})
        {
            std::optional<task_t<authority_read_result_t>> pending;
            if (gate) {
                if (const auto submission = gate->begin_submission (cancellation, cancelled_flag)) {
                    submission_guard_t guard{*gate};
                    pending.emplace (
                      submission.store->read_authority (std::move (key), cancellation));
                }
            }
            if (!pending) {
                co_return result_t<authority_read_result_t>::failure (
                  framework_error_kind_t::shutting_down, "location lookup cancelled");
            }
            gate.reset ();
            auto result = co_await await_result (std::move (*pending));
            if (is_cancelled (cancellation, cancelled_flag)) {
                co_return result_t<authority_read_result_t>::failure (
                  framework_error_kind_t::shutting_down, "location lookup cancelled");
            }
            if (!result.has_value ()) {
                co_return detail::propagate_failure<authority_read_result_t> (
                  result, "authority lookup failed");
            }
            co_return std::move (result.value ());
        }

        static task_t<std::optional<std::chrono::steady_clock::duration>>
        owner_admission_lifetime_async (std::shared_ptr<submission_gate_t> gate,
                                        std::string owner_id,
                                        location_store_cancellation_t cancellation = {},
                                        std::shared_ptr<const std::atomic_bool> cancelled_flag = {})
        {
            std::optional<task_t<owner_lease_read_result_t>> pending;
            std::chrono::system_clock::duration fencing_margin{};
            if (gate) {
                if (const auto submission = gate->begin_submission (cancellation, cancelled_flag)) {
                    fencing_margin = submission.fencing_margin;
                    submission_guard_t guard{*gate};
                    pending.emplace (
                      submission.store->read_owner_lease (std::move (owner_id), cancellation));
                }
            }
            if (!pending) {
                co_return result_t<std::optional<std::chrono::steady_clock::duration>>::failure (
                  framework_error_kind_t::shutting_down, "location lookup cancelled");
            }
            gate.reset ();
            auto result = co_await await_result (std::move (*pending));
            if (is_cancelled (cancellation, cancelled_flag)) {
                co_return result_t<std::optional<std::chrono::steady_clock::duration>>::failure (
                  framework_error_kind_t::shutting_down, "location lookup cancelled");
            }
            if (!result.has_value ()) {
                co_return detail::propagate_failure<
                  std::optional<std::chrono::steady_clock::duration>> (result,
                                                                       "owner lease lookup failed");
            }
            const auto *found = std::get_if<owner_lease_found_t> (&result.value ());
            if (found == nullptr)
                co_return std::nullopt;
            co_return admission_lifetime (found->token, found, fencing_margin);
        }

        static task_t<std::optional<std::chrono::steady_clock::duration>>
        owner_admission_lifetime_async (std::shared_ptr<submission_gate_t> gate,
                                        location_owner_token_t owner,
                                        location_store_cancellation_t cancellation = {},
                                        std::shared_ptr<const std::atomic_bool> cancelled_flag = {})
        {
            std::optional<task_t<owner_lease_read_result_t>> pending;
            std::chrono::system_clock::duration fencing_margin{};
            if (gate) {
                if (const auto submission = gate->begin_submission (cancellation, cancelled_flag)) {
                    fencing_margin = submission.fencing_margin;
                    submission_guard_t guard{*gate};
                    pending.emplace (
                      submission.store->read_owner_lease (owner.owner_id, cancellation));
                }
            }
            if (!pending) {
                co_return result_t<std::optional<std::chrono::steady_clock::duration>>::failure (
                  framework_error_kind_t::shutting_down, "location lookup cancelled");
            }
            gate.reset ();
            auto result = co_await await_result (std::move (*pending));
            if (is_cancelled (cancellation, cancelled_flag)) {
                co_return result_t<std::optional<std::chrono::steady_clock::duration>>::failure (
                  framework_error_kind_t::shutting_down, "location lookup cancelled");
            }
            if (!result.has_value ()) {
                co_return detail::propagate_failure<
                  std::optional<std::chrono::steady_clock::duration>> (result,
                                                                       "owner lease lookup failed");
            }
            const auto *found = std::get_if<owner_lease_found_t> (&result.value ());
            co_return admission_lifetime (owner, found, fencing_margin);
        }

        static task_t<bool>
        owner_available_async (std::shared_ptr<submission_gate_t> gate,
                               location_owner_token_t owner,
                               location_store_cancellation_t cancellation = {},
                               std::shared_ptr<const std::atomic_bool> cancelled_flag = {})
        {
            std::optional<task_t<owner_lease_read_result_t>> pending;
            if (gate) {
                if (const auto submission = gate->begin_submission (cancellation, cancelled_flag)) {
                    submission_guard_t guard{*gate};
                    pending.emplace (
                      submission.store->read_owner_lease (owner.owner_id, cancellation));
                }
            }
            if (!pending) {
                co_return result_t<bool>::failure (framework_error_kind_t::shutting_down,
                                                   "location lookup cancelled");
            }
            gate.reset ();
            auto result = co_await await_result (std::move (*pending));
            if (is_cancelled (cancellation, cancelled_flag)) {
                co_return result_t<bool>::failure (framework_error_kind_t::shutting_down,
                                                   "location lookup cancelled");
            }
            if (!result.has_value ())
                co_return detail::propagate_failure<bool> (result, "owner lease lookup failed");
            const auto *found = std::get_if<owner_lease_found_t> (&result.value ());
            co_return owner_is_available (owner.lease_generation, found);
        }
    };

    live_location_reader_t (location_repository_t &store, location_options_t options = {}) :
        _gate (std::make_shared<submission_gate_t> (&store, options.owner_lease_fencing_margin)),
        _store (&store),
        _options (std::move (options))
    {
    }

    ~live_location_reader_t () noexcept
    {
        std::unique_lock lock (_gate->mutex);
        _gate->closing = true;
        _gate->store = nullptr;
        _gate->idle.wait (lock, [this] { return _gate->active_submissions == 0; });
    }

    live_location_reader_t (const live_location_reader_t &) = delete;
    live_location_reader_t &operator= (const live_location_reader_t &) = delete;
    live_location_reader_t (live_location_reader_t &&) = delete;
    live_location_reader_t &operator= (live_location_reader_t &&) = delete;

    std::shared_ptr<submission_gate_t> submission_gate () const noexcept { return _gate; }

    task_t<std::optional<std::chrono::steady_clock::duration>>
    owner_admission_lifetime (std::string owner_id, location_store_cancellation_t cancellation = {})
    {
        return submission_gate_t::owner_admission_lifetime_async (_gate, std::move (owner_id),
                                                                  std::move (cancellation));
    }

    task_t<std::optional<std::chrono::steady_clock::duration>>
    owner_admission_lifetime (location_owner_token_t owner,
                              location_store_cancellation_t cancellation = {})
    {
        return submission_gate_t::owner_admission_lifetime_async (_gate, std::move (owner),
                                                                  std::move (cancellation));
    }

  private:
    static bool owner_is_available (std::int64_t lease_generation, const owner_lease_found_t *found)
    {
        return found != nullptr && found->token.lease_generation == lease_generation
               && found->lease_expires_at > found->store_now;
    }

    static std::optional<std::chrono::steady_clock::duration>
    admission_lifetime (const location_owner_token_t &owner,
                        const owner_lease_found_t *found,
                        std::chrono::system_clock::duration fencing_margin)
    {
        if (owner.owner_id.empty () || owner.lease_generation <= 0
            || !owner_is_available (owner.lease_generation, found)
            || found->token.owner_id != owner.owner_id) {
            return std::nullopt;
        }
        const auto remaining = found->lease_expires_at - found->store_now - fencing_margin;
        if (remaining <= std::chrono::system_clock::duration::zero ()) {
            return std::nullopt;
        }
        return std::chrono::duration_cast<std::chrono::steady_clock::duration> (remaining);
    }

  public:
    task_t<location_page_t<mesh_node_descriptor_t>>
    list_mesh_nodes (std::string mesh_name, location_page_request_t page = {})
    {
        return live_page (_store->list_mesh_nodes (std::move (mesh_name), std::move (page)));
    }

    struct mesh_source_t
    {
        mesh_node_descriptor_t descriptor;
        std::chrono::steady_clock::time_point admission_deadline;
        bool available () const noexcept
        {
            return std::chrono::steady_clock::now () < admission_deadline;
        }
    };
    using mesh_sources_t = std::vector<mesh_source_t>;

    struct mesh_observation_t
    {
        mesh_sources_t sources;
        std::uint64_t generation = 0;
        mutable task_completion_source_t<void> changed;
    };

    std::shared_ptr<const mesh_observation_t> mesh_observation (const std::string &mesh_name) const
    {
        const auto catalog = std::atomic_load_explicit (&_mesh_sources, std::memory_order_acquire);
        const auto mesh = catalog->find (mesh_name);
        return mesh == catalog->end () ? nullptr : mesh->second;
    }

    // Auto-connect and request acceptance share these descriptor originals and lease deadlines.
    task_t<std::shared_ptr<const mesh_sources_t>>
    poll_mesh_sources (std::string mesh_name,
                       std::chrono::steady_clock::time_point deadline_at =
                         std::chrono::steady_clock::time_point::max (),
                       std::stop_token cancellation = {})
    {
        const auto generation = _next_poll_generation.fetch_add (1, std::memory_order_acq_rel) + 1;
        const auto fencing_margin = _options.owner_lease_fencing_margin;
        auto observation = std::make_shared<mesh_observation_t> ();
        observation->generation = generation;
        auto &sources = observation->sources;
        std::map<std::string,
                 std::pair<owner_lease_read_result_t, std::chrono::steady_clock::time_point>>
          leases;
        const auto check_can_read = [&] {
            if (cancellation.stop_requested ())
                throw framework_exception_t (framework_error_kind_t::shutting_down,
                                             "Location coordinator stopped");
            if (std::chrono::steady_clock::now () >= deadline_at)
                throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                             "Location coordinator wait timed out");
        };
        location_page_request_t page;
        do {
            check_can_read ();
            // A host that is closed because it has no peer (§5.1) still looks for one.
            auto listing = co_await observe_until (_store->list_mesh_nodes_core (mesh_name, page),
                                                   deadline_at, cancellation);
            auto listed = std::move (listing.value ());
            for (auto &descriptor : listed.items) {
                if (!leases.contains (descriptor.owner_id)) {
                    check_can_read ();
                    const auto started = std::chrono::steady_clock::now ();
                    auto reading = co_await observe_until (
                      _store->read_owner_lease (descriptor.owner_id), deadline_at, cancellation);
                    auto lease = std::move (reading.value ());
                    leases.emplace (descriptor.owner_id,
                                    std::make_pair (std::move (lease), started));
                }
                const auto &lease_observation = leases.at (descriptor.owner_id);
                const auto *lease = std::get_if<owner_lease_found_t> (&lease_observation.first);
                const auto lifetime = admission_lifetime (
                  {descriptor.owner_id, descriptor.lease_generation}, lease, fencing_margin);
                const auto deadline = lifetime ? lease_observation.second + *lifetime
                                               : std::chrono::steady_clock::time_point{};
                sources.push_back ({std::move (descriptor), deadline});
            }
            page.continuation_token = std::move (listed.continuation_token);
        } while (page.continuation_token);
        check_can_read ();
        std::sort (sources.begin (), sources.end (), [] (const auto &left, const auto &right) {
            return rid_less (left.descriptor.rid, right.descriptor.rid);
        });
        auto previous = std::atomic_load_explicit (&_mesh_sources, std::memory_order_acquire);
        do {
            const auto current = previous->find (mesh_name);
            const auto current_observation =
              current == previous->end () ? nullptr : current->second;
            if (current_observation && current_observation->generation >= observation->generation)
                break;
            auto next = std::make_shared<mesh_source_catalog_t> (*previous);
            next->insert_or_assign (mesh_name, observation);
            std::shared_ptr<const mesh_source_catalog_t> published = std::move (next);
            if (std::atomic_compare_exchange_weak_explicit (&_mesh_sources, &previous, published,
                                                            std::memory_order_release,
                                                            std::memory_order_acquire)) {
                if (current_observation)
                    current_observation->changed.complete (result_t<void>::success ());
                break;
            }
        } while (true);
        co_return std::shared_ptr<const mesh_sources_t>{observation, &sources};
    }

    std::optional<std::shared_ptr<const mesh_node_descriptor_t>>
    cached_request_source (const std::string &mesh_name,
                           const std::vector<std::uint8_t> &rid,
                           std::uint64_t generation) const
    {
        if (const auto mesh = mesh_observation (mesh_name)) {
            if (const auto *source = find_mesh_source (mesh->sources, rid, generation))
                return source_original ({mesh, &mesh->sources}, source);
        }
        return std::nullopt;
    }

    task_t<std::shared_ptr<const mesh_node_descriptor_t>> request_source (
      std::string mesh_name, const std::vector<std::uint8_t> &rid, std::uint64_t generation)
    {
        if (auto cached = cached_request_source (mesh_name, rid, generation))
            return task_t<std::shared_ptr<const mesh_node_descriptor_t>> (
              result_t<std::shared_ptr<const mesh_node_descriptor_t>>::success (
                std::move (*cached)));
        return read_request_source (std::move (mesh_name), rid, generation);
    }

  private:
    static const mesh_source_t *find_mesh_source (const mesh_sources_t &sources,
                                                  const std::vector<std::uint8_t> &rid,
                                                  std::uint64_t generation)
    {
        auto source = std::lower_bound (
          sources.begin (), sources.end (), rid, [] (const auto &candidate, const auto &identity) {
              const auto &value = candidate.descriptor.rid;
              return std::lexicographical_compare (value.data (), value.data () + value.size (),
                                                   identity.begin (), identity.end ());
          });
        for (; source != sources.end (); ++source) {
            const auto &identity = source->descriptor.rid;
            if (identity.size () != rid.size ()
                || !std::equal (rid.begin (), rid.end (), identity.data ()))
                break;
            if (source->descriptor.lifecycle_generation == generation)
                return &*source;
        }
        return nullptr;
    }

    static bool rid_less (const zlink::routing_id_t &left, const zlink::routing_id_t &right)
    {
        return std::lexicographical_compare (left.data (), left.data () + left.size (),
                                             right.data (), right.data () + right.size ());
    }

    static std::shared_ptr<const mesh_node_descriptor_t>
    source_original (const std::shared_ptr<const mesh_sources_t> &sources,
                     const mesh_source_t *source)
    {
        if (!source || !source->available ())
            return {};
        return {sources, &source->descriptor};
    }

    task_t<std::shared_ptr<const mesh_node_descriptor_t>> read_request_source (
      std::string mesh_name, std::vector<std::uint8_t> rid, std::uint64_t generation)
    {
        const auto sources = co_await poll_mesh_sources (std::move (mesh_name));
        co_return source_original (sources, find_mesh_source (*sources, rid, generation));
    }

  public:
    // Application read of every stored descriptor, for a caller that checks the owner lease itself.
    task_t<location_page_t<mesh_node_descriptor_t>>
    list_mesh_nodes_without_lease (std::string mesh_name, location_page_request_t page = {})
    {
        return _store->list_mesh_nodes (std::move (mesh_name), std::move (page));
    }

    /* Location runtime §7.4: only the operational queries call the two query reads. They report
     * what the Store holds, so a closed owner admission does not end them and a failed Store read
     * is Unavailable. The descriptors include those whose owner lease is gone. */
    task_t<location_page_t<mesh_node_descriptor_t>>
    query_mesh_nodes (std::string mesh_name, location_page_request_t page = {})
    {
        return _store->list_mesh_nodes_core (std::move (mesh_name), std::move (page));
    }

    task_t<authority_read_result_t> query_authority (authority_key_t key)
    {
        return _store->read_stored_authority (std::move (key));
    }

    task_t<authority_read_result_t> read_authority (authority_key_t key,
                                                    location_store_cancellation_t cancellation = {})
    {
        return submission_gate_t::read_authority_async (_gate, std::move (key),
                                                        std::move (cancellation));
    }

    task_t<bool> owner_available (location_owner_token_t owner,
                                  location_store_cancellation_t cancellation = {})
    {
        return submission_gate_t::owner_available_async (_gate, std::move (owner),
                                                         std::move (cancellation));
    }

    task_t<authority_scan_result_t> list_authorities (std::string prefix,
                                                      std::optional<authority_scan_cursor_t> cursor,
                                                      std::size_t limit)
    {
        return _store->list_authorities (std::move (prefix), std::move (cursor), limit);
    }

    // Keeps the listed descriptors whose owner lease is live.
    task_t<location_page_t<mesh_node_descriptor_t>>
    live_page (task_t<location_page_t<mesh_node_descriptor_t>> listed)
    {
        try {
            auto result = co_await std::move (listed);
            co_await filter_live (result.items);
            co_return std::move (result);
        }
        catch (const std::invalid_argument &error) {
            co_return result_t<location_page_t<mesh_node_descriptor_t>>::failure (
              framework_error_kind_t::internal_failure, error.what ());
        }
    }

  private:
    template <typename T> task_t<void> filter_live (std::vector<T> &rows)
    {
        std::map<std::string, owner_lease_read_result_t> leases;
        for (const auto &row : rows) {
            if (!leases.contains (row.owner_id))
                leases.emplace (row.owner_id, co_await _store->read_owner_lease (row.owner_id));
        }
        std::erase_if (rows, [&leases] (const T &row) {
            const auto *found = std::get_if<owner_lease_found_t> (&leases.at (row.owner_id));
            return !owner_is_available (row.lease_generation, found);
        });
    }

    using mesh_source_catalog_t = std::map<std::string, std::shared_ptr<const mesh_observation_t>>;
    std::shared_ptr<const mesh_source_catalog_t> _mesh_sources{
      std::make_shared<const mesh_source_catalog_t> ()};
    std::shared_ptr<submission_gate_t> _gate;
    std::atomic<std::uint64_t> _next_poll_generation{0};
    location_repository_t *_store;
    location_options_t _options;
};

} // namespace zlink::framework::runtime
