/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "../tests/support/provider_location_repository_test_access.hpp"
#include "location_store_observation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include <cstdlib>
#include <functional>
#include <map>
#include <fstream>

struct outage_lease_profile_t
{
    std::map<std::string, std::string> values;
    outage_lease_profile_t ()
    {
        const auto path = std::getenv ("ZLINK_OUTAGE_LEASE_PROFILE");
        if (!path || !*path)
            throw std::runtime_error ("ZLINK_OUTAGE_LEASE_PROFILE is required");
        std::ifstream input (path);
        if (!input)
            throw std::runtime_error ("cannot read outage lease profile");
        std::string line;
        while (std::getline (input, line)) {
            if (!line.empty () && line.back () == '\r')
                line.pop_back ();
            const auto equal = line.find ('=');
            if (equal != std::string::npos && line.front () != '#')
                values.emplace (line.substr (0, equal), line.substr (equal + 1));
        }
    }
    std::chrono::milliseconds duration (const std::string &key) const
    {
        return std::chrono::milliseconds (std::stoll (values.at (key)));
    }
};

class outage_location_store_t final : public fw::location_store_t
{
  public:
    outage_lease_profile_t profile;
    explicit outage_location_store_t (std::shared_ptr<fw::location_store_t> inner,
                                      std::string actor_id,
                                      std::string mesh,
                                      std::string node,
                                      bool target) :
        inner (std::move (inner)),
        repository (*this->inner),
        actor_key (runtime::actor_authority_key (actor_id)),
        target (target),
        mesh (std::move (mesh)),
        node (std::move (node))
    {
        cross_language::location_store_observation_t capture;
        runtime::provider_location_repository_t codecs (capture);
        codecs
          .remove_mesh_node (
            fw::mesh_node_descriptor_key_t{this->mesh, zlink::routing_id_t::from (this->node)},
            fw::location_owner_token_t{"observation", 1})
          .result ()
          .value ();
        descriptor_store_key = capture.observed_key;
    }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        fail_if_outage ();
        co_return co_await inner->read (std::move (key));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        fail_if_outage ();
        co_return co_await inner->scan (std::move (request));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        fail_if_outage ();
        if (target && !commit_released.load ()) {
            cross_language::location_store_observation_t overlay (inner.get (), &request);
            runtime::provider_location_repository_t projected (overlay);
            auto candidate = co_await projected.read_authority_core (actor_key);
            if (const auto *snapshot = std::get_if<fw::authority_snapshot_t> (&candidate);
                snapshot && snapshot->allocation.target.node_rid.value () == node) {
                auto before = co_await repository.read_authority_core (actor_key);
                if (const auto *source = std::get_if<fw::authority_snapshot_t> (&before);
                    source && source->allocation.target.node_rid.value () != node) {
                    staged.store (true);
                    co_await commit_release.task ();
                }
            }
        }

        const bool descriptor = contains_put (request, descriptor_store_key);
        auto result = co_await inner->write (std::move (request));
        if (recovering.load () && std::holds_alternative<fw::store_write_applied_t> (result)) {
            if (descriptor && !descriptor_released.load ()) {
                descriptor_held.store (true);
                co_await descriptor_release.task ();
            }
            if (descriptor)
                descriptor_delivered.store (true);
        }
        co_return result;
    }

    fw::authority_snapshot_t authority ()
    {
        auto result = repository.read_authority_core (actor_key).result ().value ();
        const auto *snapshot = std::get_if<fw::authority_snapshot_t> (&result);
        if (!snapshot)
            throw std::runtime_error ("outage actor authority is missing");
        return *snapshot;
    }

    void begin_recovery ()
    {
        recovering.store (true);
        unavailable.store (false);
    }

    static void release (std::atomic_bool &released, fw::task_completion_source_t<void> &pending)
    {
        released.store (true);
        pending.complete (fw::result_t<void>::success ());
    }

    std::shared_ptr<fw::location_store_t> inner;
    runtime::provider_location_repository_t repository;
    fw::authority_key_t actor_key;
    std::atomic_bool unavailable{false}, failure_observed{false}, recovering{false};
    std::atomic_bool descriptor_held{false}, staged{false};
    std::atomic_bool descriptor_delivered{false};
    std::atomic_bool descriptor_released{false}, commit_released{false};
    fw::task_completion_source_t<void> descriptor_release, commit_release;
    bool target;
    std::string mesh, node;

  private:
    void fail_if_outage ()
    {
        if (unavailable.load ()) {
            failure_observed.store (true);
            throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                             "injected cross-language Store outage");
        }
    }

    static bool contains_put (const fw::store_write_request_t &request, const fw::store_key_t &key)
    {
        return std::any_of (request.mutations.begin (), request.mutations.end (),
                            [&] (const auto &mutation) {
                                const auto *put = std::get_if<fw::store_put_t> (&mutation);
                                return put && put->key.value == key.value;
                            });
    }

    fw::store_key_t descriptor_store_key;
};
