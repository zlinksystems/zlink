/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/instance_spot_activation_messages.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace
{
namespace fw = zlink::framework;
using namespace framework_instance_spot_activation_fixture;
using namespace std::chrono_literals;
using fw::test::spot_host_relocation::host_t;
using fw::test::spot_host_relocation::observe;
using fw::test::spot_host_relocation::wait_budget;

constexpr auto mesh_name = "closing-workers";
constexpr auto stable_type = "worker-instance";

TEST (SpotClosingWorkers, HostShutdownClosingSignal)
{
    auto owner = std::make_shared<fw::detail::spot_node_builder_state_t> ("closing");
    auto spot = std::make_shared<fw::detail::spot_context_state_t> ();
    spot->lane_owner = owner;
    std::stop_source source;
    const auto now = std::chrono::steady_clock::now ();
    const fw::detail::spot_shutdown_deadline_t deadline{std::chrono::system_clock::now (), now,
                                                        source.get_token ()};
    EXPECT_EQ (source.get_token (), deadline.signal_at (now - 1ms));
    owner->host_lifecycle = [deadline] {
        fw::detail::host_lifecycle_snapshot_t snapshot;
        snapshot.shutdown_deadline = deadline.wall_time;
        snapshot.shutdown_at = deadline.monotonic_time;
        snapshot.cleanup_cancellation = deadline.signal;
        return snapshot;
    };
    for (auto reason :
         {fw::spot_close_reason_t::explicit_close, fw::spot_close_reason_t::host_shutdown}) {
        if (reason == fw::spot_close_reason_t::host_shutdown) {
            owner->shutdown_closing_deadline = deadline;
            owner->shutdown_closing_active.store (true);
        }
        bool invoked = false;
        spot
          ->invoke_spot_closing (
            [&] (void *, const fw::spot_closing_context_t &context,
                 std::stop_token signal) -> fw::task_t<void> {
                invoked = true;
                EXPECT_EQ (reason, context.reason);
                EXPECT_EQ (deadline.wall_time, context.deadline);
                EXPECT_TRUE (signal.stop_requested ());
                EXPECT_FALSE (source.stop_requested ());
                co_return;
            },
            spot.get (), fw::spot_closing_context_t{reason, {}}, source.get_token ())
          .result ()
          .value ();
        EXPECT_TRUE (invoked);
    }
}

struct closing_record_t
{
    fw::spot_close_reason_t reason = fw::spot_close_reason_t::explicit_close;
    std::chrono::system_clock::time_point deadline{};
    std::chrono::system_clock::time_point called_at{};
};

struct probe_state_t
{
    std::mutex mutex;
    std::map<std::string, std::shared_ptr<class worker_instance_t>> spots;
    std::map<std::string, int> closing_counts;
    std::map<std::string, closing_record_t> closing_records;
    std::atomic_bool run_worker_in_closing{false};
    std::atomic_int callback_worker_result{0};

    int closing_count (const std::string &id)
    {
        std::lock_guard lock (mutex);
        const auto it = closing_counts.find (id);
        return it == closing_counts.end () ? 0 : it->second;
    }

    std::optional<closing_record_t> closing_record (const std::string &id)
    {
        std::lock_guard lock (mutex);
        const auto it = closing_records.find (id);
        if (it == closing_records.end ())
            return std::nullopt;
        return it->second;
    }
};

class worker_instance_t final : public fw::instance_spot_t
{
  public:
    worker_instance_t (fw::instance_spot_context_t context,
                       std::shared_ptr<probe_state_t> probe,
                       bool track_on_host) :
        _context (std::move (context)), _probe (std::move (probe)), _track_on_host (track_on_host)
    {
    }

    fw::instance_spot_context_t &context () noexcept override { return _context; }
    const fw::instance_spot_context_t &context () const noexcept override { return _context; }

    void configure () override { _context.handlers ().add_handler<&worker_instance_t::read> (); }

    fw::task_t<void> on_closing (const fw::spot_closing_context_t &closing,
                                 std::stop_token) override
    {
        if (!_track_on_host)
            co_return;
        const auto id = std::string (_context.spot_id ());
        {
            std::lock_guard lock (_probe->mutex);
            ++_probe->closing_counts[id];
            _probe->closing_records[id] =
              closing_record_t{closing.reason, closing.deadline, std::chrono::system_clock::now ()};
        }
        if (_probe->run_worker_in_closing.load ()) {
            const auto value =
              co_await _context.run_io_worker ([] () -> fw::task_t<int> { co_return 99; }).async ();
            _probe->callback_worker_result.store (value);
        }
        co_return;
    }

    reply_t read (fw::message_context_t &, const request_t &) { return {value}; }

    int value = 7;

  private:
    fw::instance_spot_context_t _context;
    std::shared_ptr<probe_state_t> _probe;
    bool _track_on_host = true;
};

class worker_instance_adapter_t final : public fw::spot_relocation_adapter_t<worker_instance_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (worker_instance_t &spot, std::stop_token) override
    {
        co_return std::vector<std::byte>{static_cast<std::byte> (spot.value)};
    }

    fw::task_t<void>
    restore (worker_instance_t &spot, std::vector<std::byte> state, std::stop_token) override
    {
        if (!state.empty ())
            spot.value = std::to_integer<int> (state.at (0));
        co_return;
    }
};

struct held_worker_t
{
    std::shared_ptr<std::promise<void>> started = std::make_shared<std::promise<void>> ();
    std::shared_ptr<fw::task_completion_source_t<void>> io_release =
      std::make_shared<fw::task_completion_source_t<void>> ();
    std::shared_ptr<std::promise<void>> cpu_release = std::make_shared<std::promise<void>> ();
    std::shared_future<void> cpu_wait;
    std::atomic_bool released{false};
    std::optional<fw::task_t<int>> call;

    held_worker_t () : cpu_wait (cpu_release->get_future ().share ()) {}

    ~held_worker_t () { release (); }

    void release ()
    {
        if (released.exchange (true))
            return;
        if (!io_release->task ().await_ready ())
            io_release->complete (fw::result_t<void>::success ());
        cpu_release->set_value ();
    }

    void await_started ()
    {
        ASSERT_EQ (started->get_future ().wait_for (wait_budget), std::future_status::ready);
    }
};

fw::task_t<int> run_held_io_worker (std::shared_ptr<std::promise<void>> started,
                                    std::shared_ptr<fw::task_completion_source_t<void>> release)
{
    started->set_value ();
    co_await release->task ();
    co_return 1;
}

fw::task_t<int>
run_chained_io_worker (std::shared_ptr<worker_instance_t> spot,
                       std::shared_ptr<std::promise<void>> first_started,
                       std::shared_ptr<fw::task_completion_source_t<void>> first_release,
                       std::shared_ptr<std::promise<void>> second_started,
                       std::shared_ptr<fw::task_completion_source_t<void>> second_release,
                       std::shared_ptr<std::optional<fw::task_t<int>>> second_call)
{
    first_started->set_value ();
    co_await first_release->task ();
    second_call->emplace (spot->context ()
                            .run_io_worker ([second_started, second_release] () {
                                return run_held_io_worker (second_started, second_release);
                            })
                            .async ());
    co_return 1;
}

template <typename TContext>
std::unique_ptr<held_worker_t> start_held_worker (TContext &ctx, bool io)
{
    auto held = std::make_unique<held_worker_t> ();
    if (io) {
        held->call.emplace (
          ctx
            .run_io_worker ([started = held->started, release = held->io_release] () {
                return run_held_io_worker (started, release);
            })
            .async ());
    } else {
        held->call.emplace (
          ctx
            .run_cpu_worker ([started = held->started, wait = held->cpu_wait] () -> int {
                started->set_value ();
                (void) wait.wait_for (wait_budget);
                return 1;
            })
            .async ());
    }
    return held;
}

void configure_host (host_t &host,
                     const char *rid,
                     std::shared_ptr<fw::location_store_t> locations,
                     std::shared_ptr<fw::relocation_store_t> relocations,
                     std::shared_ptr<probe_state_t> probe,
                     bool track_on_host,
                     std::optional<std::chrono::milliseconds> idle_timeout = std::nullopt)
{
    auto &options = host.app.add_zlink_framework ();
    options.add_location_store (std::move (locations));
    if (relocations)
        options.add_relocation_store (std::move (relocations));
    options.set_default_request_timeout (5s);
    options.configure_locations ().owner_lease_renew_interval = 10ms;
    options.configure_locations ().owner_lease_fencing_margin =
      zlink::framework::test::short_owner_lease_fencing_margin;
    auto mesh = options.add_route_mesh (mesh_name)
                  .set_object_role (fw::object_role_t::server)
                  .set_routing_id (zlink::routing_id_t::from (rid))
                  .listen ("tcp://127.0.0.1:0");
    if (idle_timeout)
        mesh.set_instance_spot_idle_timeout (*idle_timeout);
    mesh.add_instance_spot_factory<worker_instance_t> (
      stable_type,
      [probe, track_on_host] (fw::instance_spot_context_t context) {
          const auto id = std::string (context.spot_id ());
          auto spot =
            std::make_shared<worker_instance_t> (std::move (context), probe, track_on_host);
          if (track_on_host) {
              std::lock_guard lock (probe->mutex);
              probe->spots[id] = spot;
          }
          return spot;
      },
      [] (auto &factory) { factory.template preserve_state_with<worker_instance_adapter_t> (); });
}

void activate_spot (host_t &host, const std::string &spot_id)
{
    auto services = host.app.advanced ().services ().build_provider ();
    auto client = host.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    const auto activated = client.request_to_spot (spot_id, request_t{})
                             .instance_spot (stable_type)
                             .timeout (wait_budget)
                             .async<reply_t> ()
                             .result ();
    ASSERT_TRUE (activated) << (activated.error () ? activated.error ()->what () : "");
    ASSERT_EQ (activated.value ().value, 7);
}

class SpotClosingWorkers : public ::testing::TestWithParam<bool>
{
};

TEST_P (SpotClosingWorkers, ExplicitCloseWaitsForWorkerWithoutBlockingOtherSpot)
{
    const bool io = GetParam ();
    auto probe = std::make_shared<probe_state_t> ();
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t host;
    configure_host (host, io ? "exp-io" : "exp-cpu", locations, nullptr, probe, true);
    ASSERT_TRUE (host.start ());

    ASSERT_NO_FATAL_FAILURE (activate_spot (host, "spot-a"));
    ASSERT_NO_FATAL_FAILURE (activate_spot (host, "spot-b"));
    std::shared_ptr<worker_instance_t> spot_a;
    std::shared_ptr<worker_instance_t> spot_b;
    {
        std::lock_guard lock (probe->mutex);
        spot_a = probe->spots.at ("spot-a");
        spot_b = probe->spots.at ("spot-b");
    }

    auto held = start_held_worker (spot_a->context (), io);
    ASSERT_NO_FATAL_FAILURE (held->await_started ());

    auto close_a = spot_a->context ().close ();
    const auto close_b = spot_b->context ().close ().result_for (wait_budget);
    ASSERT_TRUE (close_b);
    ASSERT_TRUE (close_b->value ());

    EXPECT_EQ (probe->closing_count ("spot-b"), 1);
    EXPECT_EQ (probe->closing_count ("spot-a"), 0);
    EXPECT_FALSE (close_a.await_ready ());

    held->release ();
    const auto close_a_result = close_a.result_for (wait_budget);
    ASSERT_TRUE (close_a_result);
    ASSERT_TRUE (close_a_result->value ());
    EXPECT_EQ (probe->closing_count ("spot-a"), 1);
    const auto record = probe->closing_record ("spot-a");
    ASSERT_TRUE (record.has_value ());
    EXPECT_EQ (record->reason, fw::spot_close_reason_t::explicit_close);
    EXPECT_GT (record->deadline, record->called_at + 1s);
}

TEST_P (SpotClosingWorkers, IdleEvictedDefersWhileWorkerRunsAndEvictsAfterCompletion)
{
    const bool io = GetParam ();
    auto probe = std::make_shared<probe_state_t> ();
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t host;
    configure_host (host, io ? "idle-io" : "idle-cpu", locations, nullptr, probe, true, 100ms);
    ASSERT_TRUE (host.start ());

    ASSERT_NO_FATAL_FAILURE (activate_spot (host, "idle-spot"));
    std::shared_ptr<worker_instance_t> spot;
    {
        std::lock_guard lock (probe->mutex);
        spot = probe->spots.at ("idle-spot");
    }

    auto held = start_held_worker (spot->context (), io);
    ASSERT_NO_FATAL_FAILURE (held->await_started ());

    std::this_thread::sleep_for (250ms);
    EXPECT_EQ (probe->closing_count ("idle-spot"), 0);

    held->release ();
    ASSERT_TRUE (observe ([&] { return probe->closing_count ("idle-spot") == 1; }));
    const auto record = probe->closing_record ("idle-spot");
    ASSERT_TRUE (record.has_value ());
    EXPECT_EQ (record->reason, fw::spot_close_reason_t::idle_evicted);
}

TEST_P (SpotClosingWorkers, RelocateCompletesWithoutWaitingForHeldWorkerAndShutdownWaits)
{
    const bool shutdown_while_held = GetParam ();
    auto probe = std::make_shared<probe_state_t> ();
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source;
    configure_host (source, "reloc-src", locations, relocations, probe, true);
    ASSERT_TRUE (source.start ());
    ASSERT_NO_FATAL_FAILURE (activate_spot (source, "reloc-1"));
    ASSERT_NO_FATAL_FAILURE (activate_spot (source, "reloc-2"));

    host_t target;
    configure_host (target, "reloc-dst", locations, relocations, probe, false);
    ASSERT_TRUE (target.start ());
    for (auto *host : {&source, &target}) {
        auto services = host->app.advanced ().services ().build_provider ();
        auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
        ASSERT_TRUE (observe ([&] { return routes.snapshot (mesh_name)->ready_peer_count == 1; }));
    }

    std::shared_ptr<worker_instance_t> spot1;
    {
        std::lock_guard lock (probe->mutex);
        spot1 = probe->spots.at ("reloc-1");
    }
    auto held = start_held_worker (spot1->context (), true);
    ASSERT_NO_FATAL_FAILURE (held->await_started ());

    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result_for (wait_budget);
    ASSERT_TRUE (moved);
    ASSERT_TRUE (*moved);
    ASSERT_EQ (moved->value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved->value ().reason);
    ASSERT_EQ (moved->value ().reason, fw::relocation_reason_t::none);
    EXPECT_EQ (probe->closing_count ("reloc-1"), 0);

    // Second Spot moved to target and is serving there.
    ASSERT_NO_FATAL_FAILURE (activate_spot (target, "reloc-2"));

    if (shutdown_while_held) {
        auto shutdown_done = std::make_shared<std::atomic_bool> (false);
        std::thread shutdown_thread ([&source, shutdown_done] {
            (void) source.app.shutdown (5s).result ();
            shutdown_done->store (true);
        });
        std::this_thread::sleep_for (80ms);
        EXPECT_FALSE (shutdown_done->load ());
        EXPECT_EQ (probe->closing_count ("reloc-1"), 0);

        held->release ();
        shutdown_thread.join ();
        EXPECT_TRUE (shutdown_done->load ());
    } else {
        held->release ();
        ASSERT_TRUE (observe ([&] { return probe->closing_count ("reloc-1") == 1; }));
    }

    EXPECT_EQ (probe->closing_count ("reloc-1"), 1);
    const auto record = probe->closing_record ("reloc-1");
    ASSERT_TRUE (record.has_value ());
    EXPECT_EQ (record->reason, fw::spot_close_reason_t::relocation_out);
}

INSTANTIATE_TEST_SUITE_P (CpuAndIo, SpotClosingWorkers, ::testing::Values (false, true));

TEST (SpotClosingWorkersSingle, ExplicitCloseWaitsForSecondWorkerAndAllowsCallbackWorker)
{
    auto probe = std::make_shared<probe_state_t> ();
    probe->run_worker_in_closing.store (true);
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t host;
    configure_host (host, "rearm-host", locations, nullptr, probe, true);
    ASSERT_TRUE (host.start ());

    ASSERT_NO_FATAL_FAILURE (activate_spot (host, "rearm-spot"));
    std::shared_ptr<worker_instance_t> spot;
    {
        std::lock_guard lock (probe->mutex);
        spot = probe->spots.at ("rearm-spot");
    }

    auto first_started = std::make_shared<std::promise<void>> ();
    auto first_release = std::make_shared<fw::task_completion_source_t<void>> ();
    auto second_started = std::make_shared<std::promise<void>> ();
    auto second_release = std::make_shared<fw::task_completion_source_t<void>> ();
    auto second_call = std::make_shared<std::optional<fw::task_t<int>>> ();
    auto first_call =
      spot->context ()
        .run_io_worker (
          [spot, first_started, first_release, second_started, second_release, second_call] () {
              return run_chained_io_worker (spot, first_started, first_release, second_started,
                                            second_release, second_call);
          })
        .async ();

    ASSERT_EQ (first_started->get_future ().wait_for (wait_budget), std::future_status::ready);
    auto close_task = spot->context ().close ();
    std::this_thread::sleep_for (40ms);
    EXPECT_EQ (probe->closing_count ("rearm-spot"), 0);

    first_release->complete (fw::result_t<void>::success ());
    ASSERT_EQ (second_started->get_future ().wait_for (wait_budget), std::future_status::ready);
    std::this_thread::sleep_for (40ms);
    EXPECT_EQ (probe->closing_count ("rearm-spot"), 0);

    second_release->complete (fw::result_t<void>::success ());
    const auto closed = close_task.result_for (wait_budget);
    ASSERT_TRUE (closed);
    ASSERT_TRUE (closed->value ());
    EXPECT_EQ (probe->closing_count ("rearm-spot"), 1);
    EXPECT_EQ (probe->callback_worker_result.load (), 99);
}

TEST (SpotClosingWorkersSingle, ExplicitCloseMidWaitHostShutdownWaitsAndCallsOnClosingOnce)
{
    auto probe = std::make_shared<probe_state_t> ();
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t host;
    configure_host (host, "mid-shut", locations, nullptr, probe, true);
    ASSERT_TRUE (host.start ());

    ASSERT_NO_FATAL_FAILURE (activate_spot (host, "mid-spot"));
    std::shared_ptr<worker_instance_t> spot;
    {
        std::lock_guard lock (probe->mutex);
        spot = probe->spots.at ("mid-spot");
    }

    auto held = start_held_worker (spot->context (), true);
    ASSERT_NO_FATAL_FAILURE (held->await_started ());

    auto close_task = spot->context ().close ();
    std::this_thread::sleep_for (40ms);
    EXPECT_EQ (probe->closing_count ("mid-spot"), 0);

    const auto shutdown_started = std::chrono::system_clock::now ();
    auto shutdown_done = std::make_shared<std::atomic_bool> (false);
    std::thread shutdown_thread ([&host, shutdown_done] {
        (void) host.app.shutdown (600ms).result ();
        shutdown_done->store (true);
    });
    std::this_thread::sleep_for (80ms);
    EXPECT_FALSE (shutdown_done->load ());
    EXPECT_EQ (probe->closing_count ("mid-spot"), 0);

    held->release ();
    shutdown_thread.join ();
    EXPECT_TRUE (shutdown_done->load ());
    const auto closed = close_task.result_for (wait_budget);
    ASSERT_TRUE (closed);
    EXPECT_EQ (probe->closing_count ("mid-spot"), 1);
    const auto record = probe->closing_record ("mid-spot");
    ASSERT_TRUE (record.has_value ());
    EXPECT_LE (record->deadline, shutdown_started + 2s);
}

class probe_member_t final : public fw::actor_t
{
  public:
    explicit probe_member_t (fw::actor_context_t context) : _context (std::move (context)) {}
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

  private:
    fw::actor_context_t _context;
};

class probe_member_factory_t final : public fw::actor_factory_t<probe_member_t>
{
  public:
    std::shared_ptr<probe_member_t> last_actor;
    std::mutex mutex;

    fw::task_t<std::shared_ptr<probe_member_t>> create (fw::actor_context_t context,
                                                        std::stop_token) override
    {
        auto actor = std::make_shared<probe_member_t> (std::move (context));
        {
            std::lock_guard lock (mutex);
            last_actor = actor;
        }
        co_return actor;
    }
};

class probe_entry_spot_t final : public fw::entry_spot_t<probe_member_t>
{
  public:
    explicit probe_entry_spot_t (fw::entry_spot_context_t context) : _context (std::move (context))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_request<&probe_entry_spot_t::move> ();
    }
    reply_t move (probe_member_t &actor, fw::message_context_t &, const request_t &)
    {
        actor.context ().join_spot (fw::spot_id_t ("actor-spot")).defer ();
        return {1};
    }
    fw::task_t<void> on_actor_joined (probe_member_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (probe_member_t &) override { co_return; }

  private:
    fw::entry_spot_context_t _context;
};

class actor_worker_user_spot_t final : public fw::spot_t<probe_member_t>
{
  public:
    actor_worker_user_spot_t (fw::spot_context_t context,
                              std::shared_ptr<probe_state_t> probe,
                              std::shared_ptr<held_worker_t> *held_out,
                              std::shared_ptr<std::promise<void>> left_signal) :
        _context (std::move (context)),
        _probe (std::move (probe)),
        _held_out (held_out),
        _left_signal (std::move (left_signal))
    {
    }

    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}

    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }

    fw::task_t<void> on_actor_joined (probe_member_t &) override
    {
        *_held_out = start_held_worker (_context, true);
        _left_signal->set_value ();
        co_return;
    }

    fw::task_t<void> on_leave_actor (probe_member_t &) override { co_return; }

    fw::task_t<void> on_closing (const fw::spot_closing_context_t &closing,
                                 std::stop_token) override
    {
        const auto id = std::string (_context.spot_id ());
        std::lock_guard lock (_probe->mutex);
        ++_probe->closing_counts[id];
        _probe->closing_records[id] = closing_record_t{closing.reason, closing.deadline};
        co_return;
    }

  private:
    fw::spot_context_t _context;
    std::shared_ptr<probe_state_t> _probe;
    std::shared_ptr<held_worker_t> *_held_out;
    std::shared_ptr<std::promise<void>> _left_signal;
};

TEST (SpotClosingWorkersSingle, ActorSubmittedWorkerIsWaitedBySubmittingSpotBeforeOnClosing)
{
    auto probe = std::make_shared<probe_state_t> ();
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto actor_factory = std::make_shared<probe_member_factory_t> ();
    std::shared_ptr<held_worker_t> held;
    auto left_signal = std::make_shared<std::promise<void>> ();
    std::shared_ptr<actor_worker_user_spot_t> user_spot;
    std::mutex spot_mutex;

    host_t host;
    auto &options = host.app.add_zlink_framework ();
    options.add_location_store (locations);
    options.set_default_request_timeout (5s);
    options.configure_locations ().owner_lease_renew_interval = 10ms;
    options.configure_locations ().owner_lease_fencing_margin =
      zlink::framework::test::short_owner_lease_fencing_margin;
    auto mesh = options.add_route_mesh (mesh_name)
                  .set_object_role (fw::object_role_t::server)
                  .set_routing_id (zlink::routing_id_t::from ("actor-worker-host"))
                  .listen ("tcp://127.0.0.1:0");
    mesh.add_entry_spot<probe_entry_spot_t> ([] (fw::entry_spot_context_t ctx) {
        return std::make_shared<probe_entry_spot_t> (std::move (ctx));
    });
    mesh.add_spot_factory<actor_worker_user_spot_t> (
      "actor-user-spot",
      [probe, &held, left_signal, &user_spot, &spot_mutex] (fw::spot_context_t ctx) {
          auto spot =
            std::make_shared<actor_worker_user_spot_t> (std::move (ctx), probe, &held, left_signal);
          std::lock_guard lock (spot_mutex);
          user_spot = spot;
          return spot;
      },
      [] (auto &factory) { factory.disable_relocation (); });
    mesh.add_actor_factory<probe_member_t, probe_member_factory_t> (
      "probe-member", actor_factory, [] (auto &factory) { factory.disable_relocation (); });

    ASSERT_TRUE (host.start ());

    auto services = host.app.advanced ().services ().build_provider ();
    const auto created_spot = services.get_required<fw::spot_manager_t> ()
                                .get_or_create (fw::spot_id_t ("actor-spot"), "actor-user-spot")
                                .async ()
                                .result_for (wait_budget);
    ASSERT_TRUE (created_spot && *created_spot);

    const auto created_actor = services.get_required<fw::actor_manager_t> ()
                                 .get_or_create (fw::actor_id_t ("actor-w-1"), "probe-member")
                                 .async ()
                                 .result_for (wait_budget);
    ASSERT_TRUE (created_actor && *created_actor);

    const auto moved = services.get_required<fw::actor_client_t> ()
                         .request (fw::actor_id_t ("actor-w-1"), request_t{})
                         .async<reply_t> ()
                         .result_for (wait_budget);
    ASSERT_TRUE (moved && *moved);

    ASSERT_EQ (left_signal->get_future ().wait_for (wait_budget), std::future_status::ready);
    ASSERT_TRUE (held);
    ASSERT_NO_FATAL_FAILURE (held->await_started ());

    std::shared_ptr<actor_worker_user_spot_t> spot;
    {
        std::lock_guard lock (spot_mutex);
        spot = user_spot;
    }
    ASSERT_TRUE (spot);
    std::shared_ptr<probe_member_t> actor;
    {
        std::lock_guard lock (actor_factory->mutex);
        actor = actor_factory->last_actor;
    }
    ASSERT_TRUE (actor);
    ASSERT_TRUE (spot->context ().leave_actor (*actor).result_for (wait_budget));

    auto close_task = spot->context ().close ();
    std::this_thread::sleep_for (40ms);
    EXPECT_EQ (probe->closing_count ("actor-spot"), 0);

    held->release ();
    const auto closed = close_task.result_for (wait_budget);
    ASSERT_TRUE (closed);
    ASSERT_TRUE (closed->value ());
    EXPECT_EQ (probe->closing_count ("actor-spot"), 1);
}

} // namespace
