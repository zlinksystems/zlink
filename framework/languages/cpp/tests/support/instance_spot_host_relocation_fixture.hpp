/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/instance_spot_activation_messages.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/relocation_completion_store.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <ranges>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace framework_instance_spot_host_relocation_fixture
{
namespace fw = zlink::framework;
using namespace framework_instance_spot_activation_fixture;
using namespace std::chrono_literals;

constexpr auto mesh_name = "instance-host-relocation";
constexpr auto stable_type = "player-quest";
constexpr auto source_rid = "instance-source";
constexpr auto target_rid = "instance-target";
constexpr auto spot_id = "instance-alice";
using fw::test::spot_host_relocation::host_t;
using fw::test::spot_host_relocation::observe;
using fw::test::spot_host_relocation::wait_budget;

class counted_location_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        if (key.value == authority_key.value) {
            authority_reads.fetch_add (1, std::memory_order_relaxed);
            if (hold_authority_read_when && !authority_read_held.load ()
                && hold_authority_read_when () && !authority_read_held.exchange (true))
                return read_while_held (std::move (key));
        }
        return inner.read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (hold_authority_write.load ()
            && std::ranges::any_of (request.mutations,
                                    [this] (const auto &entry) {
                                        const auto *put = std::get_if<fw::store_put_t> (&entry);
                                        return put && put->key.value == authority_key.value;
                                    })
            && hold_authority_write.exchange (false))
            return write_then_hold (std::move (request));
        if (pause_target_commit && std::ranges::any_of (request.mutations, [] (const auto &entry) {
                const auto *put = std::get_if<fw::store_put_t> (&entry);
                return put
                       && put->key.value.starts_with (
                         fw::runtime::relocation_completion::key_prefix);
            }))
            return write_after_preserve (std::move (request));
        if (remove_after_prepared && !prepared_authority_removed.load ()
            && std::ranges::any_of (request.mutations, [this] (const auto &mutation) {
                   const auto *put = std::get_if<fw::store_put_t> (&mutation);
                   if (!put || put->key.value != authority_key.value)
                       return false;
                   const auto record = nlohmann::json::parse (put->bytes);
                   const auto aggregate = record.find ("aggregate");
                   if (aggregate == record.end ())
                       return false;
                   const auto relocation = aggregate->find ("relocation");
                   return relocation != aggregate->end ()
                          && relocation->value ("phase", "") == "prepared";
               }))
            return write_prepared_then_remove (std::move (request));
        return inner.write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }

    fw::task_t<fw::store_write_result_t> remove_owner_lease (const std::string &owner_id)
    {
        fw::store_write_request_t remove;
        remove.mutations.emplace_back (
          fw::store_delete_t{{std::string ("owner-lease") + '\0' + owner_id}});
        return inner.write (std::move (remove));
    }

    fw::task_t<fw::store_write_result_t> remove_authority ()
    {
        fw::store_write_request_t remove;
        remove.mutations.emplace_back (fw::store_delete_t{authority_key});
        return inner.write (std::move (remove));
    }

    std::atomic<unsigned> authority_reads{0};
    // Holds the first authority read for which the predicate is true. The read sees the Store as
    // it was before the hold, or as it is after the release when read_after_release is set. Set
    // both before a host starts.
    std::function<bool ()> hold_authority_read_when;
    bool read_after_release = false;
    std::atomic<bool> authority_read_held{false};
    fw::task_completion_source_t<void> authority_read_waiting;
    fw::task_completion_source_t<void> release_authority_read;
    // Commits the next authority write and holds its reply from the writer.
    std::atomic<bool> hold_authority_write{false};
    fw::task_completion_source_t<void> authority_write_committed;
    fw::task_completion_source_t<void> release_authority_write;
    bool pause_target_commit = false;
    fw::task_completion_source_t<void> target_commit_waiting;
    fw::task_completion_source_t<void> release_target_commit;
    fw::task_completion_source_t<bool> target_commit_applied;
    bool remove_after_prepared = false;
    std::atomic<bool> prepared_authority_removed{false};

  private:
    fw::task_t<fw::store_read_result_t> read_while_held (fw::store_key_t key)
    {
        auto result = co_await inner.read (key);
        authority_read_waiting.complete (fw::result_t<void>::success ());
        co_await release_authority_read.task ();
        if (read_after_release)
            result = co_await inner.read (std::move (key));
        co_return std::move (result);
    }

    fw::task_t<fw::store_write_result_t> write_then_hold (fw::store_write_request_t request)
    {
        auto result = co_await inner.write (std::move (request));
        authority_write_committed.complete (fw::result_t<void>::success ());
        co_await release_authority_write.task ();
        co_return std::move (result);
    }

    fw::task_t<fw::store_write_result_t> write_after_preserve (fw::store_write_request_t request)
    {
        target_commit_waiting.complete (fw::result_t<void>::success ());
        co_await release_target_commit.task ();
        auto result = co_await inner.write (std::move (request));
        target_commit_applied.complete (
          fw::result_t<bool>::success (std::holds_alternative<fw::store_write_applied_t> (result)));
        co_return std::move (result);
    }

    fw::task_t<fw::store_write_result_t>
    write_prepared_then_remove (fw::store_write_request_t request)
    {
        auto result = co_await inner.write (std::move (request));
        if (const auto *applied = std::get_if<fw::store_write_applied_t> (&result)) {
            for (const auto &put : applied->put_versions) {
                if (put.key.value != authority_key.value)
                    continue;
                // Target receives a successful Prepared CAS. Its commit and source
                // settlement then see the missing authority.
                fw::store_write_request_t remove;
                remove.conditions.emplace_back (
                  fw::store_version_condition_t{authority_key, put.version});
                remove.mutations.emplace_back (fw::store_delete_t{authority_key});
                const auto removed = co_await inner.write (std::move (remove));
                prepared_authority_removed =
                  std::holds_alternative<fw::store_write_applied_t> (removed);
                break;
            }
        }
        co_return std::move (result);
    }

    // The location repository passes a NUL-delimited authority preimage to the Store.
    const fw::store_key_t authority_key{
      std::string (std::string_view{"authority\0spot\0", sizeof ("authority\0spot\0") - 1})
      + spot_id};
    fw::runtime::in_memory_location_store_t inner;
};

class instance_t final : public fw::instance_spot_t
{
  public:
    instance_t (fw::instance_spot_context_t context, std::atomic<unsigned> &restores) :
        restores (restores), _context (std::move (context))
    {
    }
    fw::instance_spot_context_t &context () noexcept override { return _context; }
    const fw::instance_spot_context_t &context () const noexcept override { return _context; }

    void configure () override
    {
        _context.handlers ().add_handler<&instance_t::add> ();
        _context.handlers ().add_handler<&instance_t::read> ();
    }

    fw::task_t<void> on_closing (const fw::spot_closing_context_t &, std::stop_token) override
    {
        if (closing)
            co_await closing ();
    }

    std::function<fw::task_t<void> ()> closing;
    std::function<fw::task_t<void> ()> restoring;

    void add (fw::message_context_t &context, const event_t &event)
    {
        value = value * 10 + event.value;
        if (context.metadata.find ("relay") == "send")
            ++tagged_sends;
        ++sends;
    }
    reply_t read (fw::message_context_t &context, const request_t &)
    {
        if (context.metadata.find ("relay") == "request")
            ++tagged_requests;
        ++requests;
        return {value};
    }

    std::atomic<unsigned> sends = 0;
    std::atomic<unsigned> requests = 0;
    std::atomic<unsigned> tagged_sends = 0;
    std::atomic<unsigned> tagged_requests = 0;

    int value = 0;
    std::atomic<unsigned> &restores;

  private:
    fw::instance_spot_context_t _context;
};

class instance_adapter_t final : public fw::spot_relocation_adapter_t<instance_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (instance_t &spot, std::stop_token) override
    {
        co_return std::vector<std::byte>{static_cast<std::byte> (spot.value)};
    }

    fw::task_t<void>
    restore (instance_t &spot, std::vector<std::byte> state, std::stop_token) override
    {
        if (spot.restoring)
            co_await spot.restoring ();
        spot.value = std::to_integer<int> (state.at (0));
        ++spot.restores;
        co_return;
    }
};

struct temporary_flow_files_t
{
    std::vector<std::filesystem::path> paths;
    ~temporary_flow_files_t ()
    {
        if (::testing::Test::HasFailure ())
            return;
        for (const auto &path : paths) {
            std::error_code error;
            std::filesystem::remove (path, error);
        }
    }
};

class InstanceSpotHostRelocation : public ::testing::Test
{
  protected:
    void configure (host_t &host, const char *rid)
    {
        auto &options = host.app.add_zlink_framework ();
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin = 1ms;
        auto &dispatch =
          options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        if (std::string_view (rid) == target_rid) {
            fw::detail::dispatch_options_access_t::set_observer_for_tests (
              dispatch, [this] (const fw::message_flow_event_t &event) {
                  if (observe_target_flow)
                      observe_target_flow (event);
                  if (event.outcome == fw::message_flow_outcome_t::admitted
                      && event.spot_id == spot_id) {
                      if (event.message_kind == fw::dispatch_message_kind_t::send)
                          ++target_admitted_sends;
                      if (event.message_kind == fw::dispatch_message_kind_t::request)
                          ++target_admitted_requests;
                  }
                  if (event.outcome != fw::message_flow_outcome_t::reply_received
                      || event.target_rid != source_rid)
                      return;
                  const auto failure = fw::detail::framework_error (event.exception);
                  if (failure && failure->kind () == fw::framework_error_kind_t::unavailable)
                      ++unavailable_replies;
              });
        }
        static std::atomic<std::uint64_t> next_flow{0};
        const auto unique =
          std::chrono::steady_clock::now ().time_since_epoch ().count () + next_flow.fetch_add (1);
        const auto flow =
          std::filesystem::temp_directory_path ()
          / ("zlink-instance-host-relocation-" + std::to_string (unique) + "-" + rid + ".flow");
        flow_paths.paths.push_back (flow);
        host.app.logging ().use_file (flow.string ());
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_instance_spot_factory<instance_t> (
            stable_type,
            [this, rid] (fw::instance_spot_context_t context) {
                auto spot = std::make_shared<instance_t> (std::move (context), restores);
                if (std::string_view (rid) == source_rid) {
                    source_spot = spot;
                } else {
                    ++target_activations;
                    spot->restoring = restoring;
                    target_spot = spot;
                }
                return spot;
            },
            [] (auto &factory) { factory.template preserve_state_with<instance_adapter_t> (); });
    }

    void start_source ()
    {
        configure (source, source_rid);
        ASSERT_TRUE (source.start ());
        auto services = source.app.advanced ().services ().build_provider ();
        auto client = source.app.advanced ().zlink ().route_client (
          services.get_required<fw::serializer_registry_t> ());
        const auto activated = client.request_to_spot (spot_id, request_t{})
                                 .instance_spot (stable_type)
                                 .timeout (wait_budget)
                                 .async<reply_t> ()
                                 .result ();
        ASSERT_TRUE (activated) << (activated.error () ? activated.error ()->what () : "");
        ASSERT_EQ (activated.value ().value, 0);
        ASSERT_TRUE (source_spot);
    }

    void start_target ()
    {
        configure (target, target_rid);
        ASSERT_TRUE (target.start ());
        // Each host marks its peer ready on its own handshake, and a send without a ready route
        // ends Unavailable at once (submit-and-completion section 5). Tests send from either host.
        for (auto *host : {&source, &target}) {
            auto services = host->app.advanced ().services ().build_provider ();
            auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
            ASSERT_TRUE (
              observe ([&] { return routes.snapshot (mesh_name)->ready_peer_count == 1; }));
        }
    }

    fw::authority_read_result_t read_authority (const char *id = spot_id)
    {
        auto services = source.app.advanced ().services ().build_provider ();
        return services.get_required<fw::location_repository_t> ()
          .read_authority (fw::runtime::spot_authority_key (id))
          .result ()
          .value ();
    }

    void check_ready_command_during_restore (bool commit, bool relay_send, bool reject_request);

    void relocate ()
    {
        const auto moved = source.app
                             .relocate ({.mode = fw::relocation_mode_t::planned_maintenance,
                                         .deadline = wait_budget})
                             .result ();
        ASSERT_TRUE (moved);
        ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
          << "reason=" << static_cast<int> (moved.value ().reason);
    }

    std::atomic<unsigned> restores = 0;
    std::atomic<unsigned> target_activations = 0;
    std::atomic<unsigned> unavailable_replies = 0;
    std::atomic<unsigned> target_admitted_sends = 0;
    std::atomic<unsigned> target_admitted_requests = 0;
    std::function<fw::task_t<void> ()> restoring;
    std::function<void (const fw::message_flow_event_t &)> observe_target_flow;
    std::shared_ptr<instance_t> source_spot;
    std::shared_ptr<instance_t> target_spot;
    std::shared_ptr<counted_location_store_t> locations =
      std::make_shared<counted_location_store_t> ();
    std::shared_ptr<fw::runtime::in_memory_relocation_store_t> relocations =
      std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    temporary_flow_files_t flow_paths;
    host_t source;
    host_t target;
};

} // namespace framework_instance_spot_host_relocation_fixture
