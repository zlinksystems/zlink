/* SPDX-License-Identifier: Elastic-2.0 */

// A request that waits for admission leaves the sender when its deadline passes or its
// caller is cancelled. The peer receives a request that already failed only when the
// binding had started to resubmit it by then.

#include "accepted_request_hook.hpp"
#include "mailbox_claim_fixture.hpp"
#include "one_job_capacity.hpp"
#include "raw_mesh_node_owner_test_access.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/backend/raw_route_port.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/foundation/operation_registry.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime_failure_fixture.hpp"

#include <zlink.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <latch>
#include <memory>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace
{
namespace fw = zlink::framework;
namespace backend = fw::detail::backend;
namespace foundation = fw::runtime::foundation;
namespace mesh = fw::runtime::mesh;
using namespace std::chrono_literals;

constexpr auto step_limit = 10s;
constexpr auto long_timeout = 60s;

enum class outcome_t
{
    none,
    ok,
    timed_out,
    cancelled,
    other
};

struct call_t
{
    std::string tag;
    std::shared_ptr<fw::task_completion_source_t<void>> admitted =
      std::make_shared<fw::task_completion_source_t<void>> ();
    // BACKPRESSURED was observed: an immediate submission reports admission before it returns.
    bool waited = false;
    std::atomic_int terminals{0};
    std::atomic<outcome_t> outcome{outcome_t::none};
    // The sender's copy of the message is gone, now and when the failure was reported.
    std::atomic_bool released{false};
    std::atomic_bool released_at_terminal{false};

    void finish (outcome_t value)
    {
        released_at_terminal.store (released.load ());
        outcome.store (value);
        terminals.fetch_add (1);
    }

    void observe_submission ()
    {
        const auto task = admitted->task ();
        waited = !task.await_ready ();
    }
};
using call_ptr = std::shared_ptr<call_t>;

std::vector<std::uint8_t> bytes (const std::string &value)
{
    return {value.begin (), value.end ()};
}

// Returns after every completion that was handed to the dispatcher before this call has run:
// all of its workers have to meet behind them.
void drain_completions ()
{
    const auto workers =
      static_cast<std::ptrdiff_t> (fw::detail::completion_dispatcher_worker_count ());
    const auto met = std::make_shared<std::latch> (workers);
    for (std::ptrdiff_t index = 0; index < workers; ++index)
        fw::detail::dispatch_completion ([met] { met->arrive_and_wait (); }, false, met.get ());
    met->wait ();
}

class link_t
{
  public:
    virtual ~link_t () = default;
    // Stops the peer's receive and leaves one one-way message waiting behind the pause.
    virtual bool block () = 0;
    virtual void resume () = 0;
    virtual call_ptr submit (std::string tag, std::chrono::milliseconds timeout) = 0;
    // A request whose submission does not occupy what serves the deadlines, so that its
    // deadline can be served while the submission still runs.
    virtual call_ptr submit_beside_deadlines (std::string tag, std::chrono::milliseconds timeout)
    {
        return submit (std::move (tag), timeout);
    }
    virtual bool deadline_was_served () const = 0;
    // The request submitted last, also while its submission still runs.
    const call_t &latest () const { return *_latest; }
    virtual void pump_source () = 0;
    virtual void pump_target () = 0;
    virtual void close_source () = 0;
    virtual std::size_t pending () const = 0;
    virtual bool tracks_messages () const { return false; }
    // A node closes while its receive role still runs. The owner of a DEALER's poller
    // stops waiting on it first.
    virtual bool closes_while_pumping () const { return false; }

    bool until (const std::function<bool ()> &done)
    {
        const auto limit = std::chrono::steady_clock::now () + step_limit;
        while (!done ()) {
            if (std::chrono::steady_clock::now () >= limit)
                return false;
            pump_source ();
            if (!_blocked)
                pump_target ();
            std::this_thread::yield ();
        }
        return true;
    }

    std::size_t arrived (const std::string &prefix) const
    {
        return static_cast<std::size_t> (
          std::count_if (_arrived.begin (), _arrived.end (), [&] (const std::string &tag) {
              return tag.compare (0, prefix.size (), prefix) == 0;
          }));
    }

    bool one_way_settled () const { return !_waiting_send || _waiting_send->await_ready (); }
    std::size_t one_way_count () const noexcept { return _one_way; }

  protected:
    static std::string wrap (const std::string &tag) { return "<tag:" + tag + ">"; }

    call_ptr new_call (std::string tag)
    {
        _latest = std::make_shared<call_t> ();
        _latest->tag = std::move (tag);
        return _latest;
    }

    void record_arrival (std::string_view body)
    {
        const auto begin = body.find ("<tag:");
        const auto end = begin == body.npos ? body.npos : body.find ('>', begin);
        _arrived.push_back (end == body.npos
                              ? std::string ("unknown")
                              : std::string (body.substr (begin + 5, end - begin - 5)));
    }

    virtual zlink::socket_monitor_t monitor_source () = 0;

    // The peer's pause returns before this side applies it. Until then room still opens
    // and a request can go out at once, so wait for the pause itself.
    bool send_behind_the_pause (
      const std::function<fw::task_t<zlink::submit_result_t> (std::string)> &send)
    {
        _blocked = true;
        const auto monitor = monitor_source ();
        if (!until ([&] { return monitor.status ().flow_paused_connections != 0; }))
            return false;
        auto sent = send (wrap ("oneway-" + std::to_string (_one_way)));
        ++_one_way;
        if (sent.await_ready ())
            return false;
        _waiting_send.emplace (std::move (sent));
        return true;
    }

    bool _blocked = false;

  private:
    call_ptr _latest;
    std::vector<std::string> _arrived;
    std::optional<fw::task_t<zlink::submit_result_t>> _waiting_send;
    std::size_t _one_way = 0;
};

class client_server_link_t final : public link_t
{
  public:
    client_server_link_t ()
    {
        _context.options ().auto_hwm_enabled (false);
        _source.emplace (_context);
        _target.emplace (_context);
        _source->options ().linger (0ms);
        _target->options ().linger (0ms);
        _source->options ().send_hwm (zlink::byte_count_t::bytes (16));
        _target->options ().recv_hwm (zlink::byte_count_t::bytes (16));
        static std::atomic_int number{0};
        const auto endpoint =
          "inproc://request-withdrawal-" + std::to_string (number.fetch_add (1));
        _target->bind (endpoint);
        auto ready = monitor_source ();
        _source->connect (endpoint);
        const auto limit = std::chrono::steady_clock::now () + step_limit;
        while (!ready.recv (zlink::recv_flags_t::dontwait)
               && std::chrono::steady_clock::now () < limit)
            std::this_thread::sleep_for (1ms);
        ready.close ();
        _port.emplace (*_source, nullptr, &_source_poller);
        _target_port.emplace (*_target);
    }

    ~client_server_link_t () override
    {
        close_source ();
        _target_port->close ();
        _target->close ();
    }

    bool block () override
    {
        _target->set_receive_flow_state (zlink::receive_flow_state_t::paused);
        return send_behind_the_pause ([&] (std::string body) {
            return _port->send_result (backend::raw_message_t{bytes (body)});
        });
    }

    void resume () override
    {
        _blocked = false;
        _target->set_receive_flow_state (zlink::receive_flow_state_t::running);
    }

    call_ptr submit (std::string tag, std::chrono::milliseconds timeout) override
    {
        auto call = new_call (std::move (tag));
        struct body_t
        {
            std::vector<std::uint8_t> bytes;
            call_ptr call;
        };
        auto body = std::make_unique<body_t> (body_t{bytes (wrap (call->tag)), call});
        auto message = zlink::advanced::external_message_t::from (
          std::span<std::uint8_t> (body->bytes),
          [] (void *, void *hint) {
              const std::unique_ptr<body_t> owned (static_cast<body_t *> (hint));
              owned->call->released.store (true);
          },
          body.get ());
        (void) body.release ();
        _port->request_message (
          std::move (message), timeout, {}, call->admitted, std::nullopt,
          fw::detail::request_callback_t<const fw::result_t<backend::raw_request_completion_t> &> (
            [call] (const fw::result_t<backend::raw_request_completion_t> &result) {
                call->finish (classify (result));
            }),
          _pending, true);
        call->observe_submission ();
        return call;
    }

    // The port starts to watch a deadline only when the submission has returned.
    bool deadline_was_served () const override { return true; }

    void pump_source () override
    {
        zlink::poll_event_t event;
        (void) _source_poller.wait (&event, 1, 0ms);
    }

    void pump_target () override
    {
        for (;;) {
            auto received = _target_port->receive_if_ready (
              _target_port->poll (0ms).value_or (zlink::poll_event_flag_t::none));
            if (!received)
                return;
            const auto body = received->parts ().front ().bytes ();
            record_arrival ({reinterpret_cast<const char *> (body.data ()), body.size ()});
            if (received->reply_token ())
                (void) _target_port->reply (*received, backend::raw_message_t{bytes ("reply")});
        }
    }

    void close_source () override
    {
        if (!_source)
            return;
        _port->close ();
        _source->close ();
        _source.reset ();
    }

    std::size_t pending () const override { return _pending->load (); }
    bool tracks_messages () const override { return true; }

  protected:
    zlink::socket_monitor_t monitor_source () override
    {
        return _source->monitor_open (zlink::monitor_event::connection_ready);
    }

  private:
    static outcome_t classify (const fw::result_t<backend::raw_request_completion_t> &result)
    {
        if (result)
            return result.value ().terminal == zlink::request_result_t::ok ? outcome_t::ok
                   : result.value ().terminal == zlink::request_result_t::timed_out
                     ? outcome_t::timed_out
                     : outcome_t::other;
        try {
            std::rethrow_exception (result.exception ());
        }
        catch (const std::exception &error) {
            if (fw::detail::is_cancellation_exception (error))
                return outcome_t::cancelled;
        }
        return result.error_kind () == fw::framework_error_kind_t::deadline_exceeded
                 ? outcome_t::timed_out
                 : outcome_t::other;
    }

    fw::completion_owner_t _completions;
    zlink::context_t _context;
    std::optional<zlink::dealer_socket_t> _source;
    std::optional<zlink::router_socket_t> _target;
    zlink::poller_t _source_poller;
    std::optional<backend::raw_dealer_port_t> _port;
    std::optional<backend::raw_route_port_t> _target_port;
    std::shared_ptr<std::atomic_size_t> _pending = std::make_shared<std::atomic_size_t> (0);
};

class route_mesh_link_t final : public link_t
{
  public:
    route_mesh_link_t ()
    {
        _context->options ().auto_hwm_enabled (false);
        _jobs =
          std::make_shared<fw::runtime::application_job_queue_t> (fw::test::one_job_capacity ());
        auto target_options = options ("withdrawal-target");
        target_options.application_jobs = _jobs;
        _source =
          std::make_unique<mesh::raw_mesh_node_owner_t> (options ("withdrawal-source"), _context);
        _target =
          std::make_unique<mesh::raw_mesh_node_owner_t> (std::move (target_options), _context);
        _source->start ();
        _target->start ();
        const auto source = _source->topology ().local_descriptor ();
        const auto target = _target->topology ().local_descriptor ();
        _target_rid = target.node_routing_id;
        _target->expect_peer (source);
        const bool connected = _source->connect_peer (_target->endpoint (), target);
        EXPECT_TRUE (connected);
        const auto ready = [] (mesh::raw_mesh_node_owner_t &node, const auto &rid) {
            const auto peer = node.topology ().peer (rid);
            return peer && peer->ready;
        };
        EXPECT_TRUE (until ([&] {
            (void) _source->observe_routes ();
            (void) _target->observe_routes ();
            return ready (*_source, target.node_routing_id)
                   && ready (*_target, source.node_routing_id);
        }));
    }

    ~route_mesh_link_t () override
    {
        _permit.reset ();
        close_source ();
        _target->close ();
    }

    bool block () override
    {
        _permit =
          _jobs->try_reserve_supply (fw::runtime::application_job_queue_t::source_kind_t::pausable);
        if (!_permit)
            return false;
        _permit->mark_queued (0);
        _jobs->publish_pressure ();
        return send_behind_the_pause ([&] (std::string body) {
            return _source->send_to_node_result (_target_rid, payload (body));
        });
    }

    void resume () override
    {
        _blocked = false;
        _permit.reset ();
    }

    call_ptr submit (std::string tag, std::chrono::milliseconds timeout) override
    {
        auto call = new_call (std::move (tag));
        (void) _source->request_to_node (_target_rid, payload (wrap (call->tag)), timeout,
                                         finish_from_terminal (call), std::nullopt, call->admitted);
        call->observe_submission ();
        return call;
    }

    // The node submits an application request on its lane, where it serves the deadlines too.
    // It submits an infrastructure request on the caller's thread.
    call_ptr submit_beside_deadlines (std::string tag, std::chrono::milliseconds timeout) override
    {
        auto call = new_call (std::move (tag));
        const auto source = _source->topology ().local_descriptor ();
        const auto target = _target->topology ().local_descriptor ();
        const auto unix_deadline = std::chrono::duration_cast<std::chrono::milliseconds> (
          (std::chrono::system_clock::now () + timeout).time_since_epoch ());
        _operations_before = _source->pending_operation_count ();
        (void) _source->request_user_spot_close (
          _target_rid,
          {0,
           {source.lifecycle_generation, 1},
           source.node_routing_id,
           source.lifecycle_generation,
           {call->tag, 1, _target_rid, target.lifecycle_generation, 1, "store"},
           static_cast<std::uint64_t> (unix_deadline.count ())},
          std::chrono::steady_clock::now () + timeout, finish_from_terminal (call));
        return call;
    }

    bool deadline_was_served () const override
    {
        return _source->pending_operation_count () == _operations_before;
    }

    void pump_source () override
    {
        (void) _source->pump_one (std::chrono::steady_clock::now ()).result ();
    }

    void pump_target () override
    {
        (void) _target->pump_one (std::chrono::steady_clock::now ()).result ();
        while (auto claim = fw::test::claim_mailbox (_target->mailbox (),
                                                     mesh::service_mailbox_domain_t::application, 1,
                                                     1024u * 1024u)) {
            auto &record = *claim->records.front ();
            std::string body;
            for (const auto &part : record.parts ()) {
                const auto view = part.bytes ();
                body.append (reinterpret_cast<const char *> (view.data ()), view.size ());
            }
            record_arrival (body);
            if (record.reply_token ())
                (void) _target->reply (record, payload ("reply"));
            (void) _target->mailbox ().release (*claim);
        }
    }

    void close_source () override
    {
        if (_source)
            _source->close ();
    }

    std::size_t pending () const override { return _source->pending_operation_count (); }
    bool closes_while_pumping () const override { return true; }

  protected:
    zlink::socket_monitor_t monitor_source () override
    {
        return mesh::raw_mesh_node_owner_test_access_t::monitor (*_source);
    }

  private:
    static foundation::operation_registry_t::callback_t finish_from_terminal (call_ptr call)
    {
        return [call = std::move (call)] (foundation::operation_terminal_t terminal, auto) {
            call->finish (
              terminal == foundation::operation_terminal_t::completed   ? outcome_t::ok
              : terminal == foundation::operation_terminal_t::timed_out ? outcome_t::timed_out
              : terminal == foundation::operation_terminal_t::cancelled ? outcome_t::cancelled
                                                                        : outcome_t::other);
        };
    }

    static fw::runtime::protocol::application_payload_t payload (const std::string &body)
    {
        return {"Question", "application/octet-stream", bytes (body)};
    }

    static mesh::raw_mesh_node_options_t options (const std::string &name)
    {
        return fw::test::runtime_failure_options (mesh::raw_mesh_node_options_t{
          mesh::service_node_descriptor_t{"withdrawal-mesh",
                                          bytes (name),
                                          1,
                                          1,
                                          "tcp://127.0.0.1:0",
                                          {{"alpha", 100}},
                                          mesh::service_node_state_t::preparing}});
    }

    fw::completion_owner_t _completions;
    std::shared_ptr<zlink::context_t> _context = std::make_shared<zlink::context_t> ();
    std::shared_ptr<fw::runtime::application_job_queue_t> _jobs;
    std::optional<fw::runtime::application_job_queue_t::permit_t> _permit;
    std::unique_ptr<mesh::raw_mesh_node_owner_t> _source;
    std::unique_ptr<mesh::raw_mesh_node_owner_t> _target;
    std::vector<std::uint8_t> _target_rid;
    std::size_t _operations_before = 0;
};

bool all_ended (const std::vector<call_ptr> &calls)
{
    return std::all_of (calls.begin (), calls.end (),
                        [] (const call_ptr &call) { return call->terminals.load () != 0; });
}

class RequestWithdrawal : public testing::TestWithParam<const char *>
{
  protected:
    void SetUp () override { connect (); }

    void connect ()
    {
        link.reset ();
        if (std::string (GetParam ()) == "ClientServer")
            link = std::make_unique<client_server_link_t> ();
        else
            link = std::make_unique<route_mesh_link_t> ();
    }

    // Resumes the peer. The request that waited behind the failed ones and a new request
    // both succeed, so everything that was still going to be sent has arrived by then.
    void verify_only_live_requests_arrive (const std::vector<call_ptr> &failed,
                                           const call_ptr &live)
    {
        EXPECT_EQ (0, live->terminals.load ());
        if (link->tracks_messages ()) {
            for (const auto &call : failed)
                EXPECT_TRUE (call->released_at_terminal.load ())
                  << call->tag << " failed while the sender still held its message";
        }
        link->resume ();
        EXPECT_TRUE (link->until ([&] { return live->terminals.load () != 0; }))
          << "the request behind the withdrawn ones did not go out";
        const auto marker = link->submit ("marker", long_timeout);
        ASSERT_TRUE (link->until ([&] { return marker->terminals.load () != 0; }));
        EXPECT_EQ (outcome_t::ok, live->outcome.load ());
        EXPECT_EQ (outcome_t::ok, marker->outcome.load ());

        EXPECT_EQ (0u, link->arrived ("failed-")) << "the peer received a request that had failed";
        EXPECT_EQ (1u, link->arrived ("live"));
        EXPECT_EQ (1u, link->arrived ("marker"));
        for (const auto &call : failed)
            EXPECT_EQ (1, call->terminals.load ()) << call->tag;

        // A one-way send has no deadline. It stays in line and goes out.
        EXPECT_TRUE (link->until ([&] { return link->one_way_settled (); }));
        EXPECT_EQ (link->one_way_count (), link->arrived ("oneway-"));
        EXPECT_TRUE (link->until ([&] { return link->pending () == 0; }));
    }

    // After the racing rounds settle, send a marker request so every message
    // already accepted by Core has arrived at the peer before checking counts.
    void verify_race_outcomes (const std::vector<call_ptr> &calls,
                               outcome_t expected_failure,
                               const char *name)
    {
        const auto marker = link->submit ("marker", long_timeout);
        ASSERT_TRUE (link->until ([&] { return marker->terminals.load () != 0; }));
        EXPECT_EQ (outcome_t::ok, marker->outcome.load ());

        // A deadline or a cancellation can meet a resubmission that the binding already
        // started. Core can still accept that one, so a request that failed arrives. `late`
        // counts them; how many depends on timing alone.
        std::size_t answered = 0;
        std::size_t sent = 0;
        std::size_t withdrawn = 0;
        std::size_t late = 0;
        for (const auto &call : calls) {
            const auto count = link->arrived (call->tag);
            const auto admitted = call->admitted->task ();
            const bool admitted_ok = admitted.await_ready () && admitted.result ().has_value ();
            sent += count;
            EXPECT_EQ (1, call->terminals.load ()) << call->tag;
            EXPECT_LE (count, 1u) << call->tag;
            if (admitted_ok)
                EXPECT_EQ (1u, count) << call->tag;
            else
                ++withdrawn;
            if (count > 0 && !admitted_ok)
                ++late;
            if (call->outcome.load () == outcome_t::ok) {
                ++answered;
                EXPECT_EQ (1u, count) << call->tag;
            } else {
                EXPECT_EQ (expected_failure, call->outcome.load ()) << call->tag;
            }
        }
        std::printf (
          "[ WITHDRAWAL ] %s %s requests=%zu answered=%zu sent=%zu withdrawn=%zu late=%zu\n",
          GetParam (), name, calls.size (), answered, sent, withdrawn, late);
        EXPECT_TRUE (link->until ([&] { return link->pending () == 0; }));
    }

    std::unique_ptr<link_t> link;
};

TEST_P (RequestWithdrawal, ExpiredRequestsNeverReachThePeer)
{
    ASSERT_TRUE (link->block ());
    std::vector<call_ptr> failed;
    for (int index = 0; index < 8; ++index)
        failed.push_back (link->submit ("failed-" + std::to_string (index), 150ms));
    const auto live = link->submit ("live", long_timeout);
    for (const auto &call : failed)
        ASSERT_TRUE (call->waited) << call->tag;
    ASSERT_TRUE (live->waited);

    ASSERT_TRUE (link->until ([&] { return all_ended (failed); }));
    for (const auto &call : failed)
        EXPECT_EQ (outcome_t::timed_out, call->outcome.load ()) << call->tag;
    verify_only_live_requests_arrive (failed, live);
}

TEST_P (RequestWithdrawal, CancelledRequestsNeverReachThePeer)
{
    ASSERT_TRUE (link->block ());
    std::stop_source caller;
    std::vector<call_ptr> failed;
    {
        const fw::detail::ambient_context_scope_t scope (nullptr, nullptr, caller.get_token ());
        for (int index = 0; index < 8; ++index)
            failed.push_back (link->submit ("failed-" + std::to_string (index), long_timeout));
    }
    const auto live = link->submit ("live", long_timeout);
    for (const auto &call : failed)
        ASSERT_TRUE (call->waited) << call->tag;
    ASSERT_TRUE (live->waited);

    caller.request_stop ();
    EXPECT_TRUE (link->until ([&] { return all_ended (failed); }));
    for (const auto &call : failed)
        EXPECT_EQ (outcome_t::cancelled, call->outcome.load ()) << call->tag;
    verify_only_live_requests_arrive (failed, live);
}

TEST_P (RequestWithdrawal, DeadlineAndNewRoomAgreeOnOneResult)
{
    std::vector<call_ptr> calls;
    for (int round = 0; round < 60; ++round) {
        ASSERT_TRUE (link->block ()) << "round " << round;
        const auto first = static_cast<std::ptrdiff_t> (calls.size ());
        for (int index = 0; index < 6; ++index)
            calls.push_back (
              link->submit ("race-" + std::to_string (round) + "-" + std::to_string (index) + ".",
                            std::chrono::milliseconds (1 + index)));
        const auto resume_at =
          std::chrono::steady_clock::now () + std::chrono::microseconds ((round % 10) * 500);
        while (std::chrono::steady_clock::now () < resume_at)
            link->pump_source ();
        link->resume ();
        const std::vector<call_ptr> current (calls.begin () + first, calls.end ());
        ASSERT_TRUE (link->until ([&] { return all_ended (current) && link->one_way_settled (); }))
          << "round " << round;
    }
    verify_race_outcomes (calls, outcome_t::timed_out, "deadline");
}

TEST_P (RequestWithdrawal, CancelAndNewRoomAgreeOnOneResult)
{
    std::vector<call_ptr> calls;
    for (int round = 0; round < 60; ++round) {
        ASSERT_TRUE (link->block ()) << "round " << round;
        std::stop_source caller;
        const auto first = static_cast<std::ptrdiff_t> (calls.size ());
        {
            const fw::detail::ambient_context_scope_t scope (nullptr, nullptr, caller.get_token ());
            for (int index = 0; index < 6; ++index)
                calls.push_back (link->submit ("cancel-race-" + std::to_string (round) + "-"
                                                 + std::to_string (index) + ".",
                                               long_timeout));
        }
        const std::vector<call_ptr> current (calls.begin () + first, calls.end ());
        for (const auto &call : current)
            ASSERT_TRUE (call->waited) << call->tag;

        const auto stop_at =
          std::chrono::steady_clock::now () + std::chrono::microseconds ((round % 10) * 500);
        std::thread stopper ([&caller, stop_at] {
            while (std::chrono::steady_clock::now () < stop_at)
                std::this_thread::yield ();
            caller.request_stop ();
        });
        link->resume ();
        const bool ended =
          link->until ([&] { return all_ended (current) && link->one_way_settled (); });
        stopper.join ();
        ASSERT_TRUE (ended) << "round " << round;
    }
    verify_race_outcomes (calls, outcome_t::cancelled, "cancel");
}

TEST_P (RequestWithdrawal, CloseEndsWaitingRequests)
{
    ASSERT_TRUE (link->block ());
    std::vector<call_ptr> calls;
    for (int index = 0; index < 4; ++index)
        calls.push_back (link->submit ("closed-" + std::to_string (index), long_timeout));
    for (const auto &call : calls)
        ASSERT_TRUE (call->waited) << call->tag;

    link->close_source ();
    const auto limit = std::chrono::steady_clock::now () + step_limit;
    while (!all_ended (calls) && std::chrono::steady_clock::now () < limit)
        std::this_thread::sleep_for (1ms);
    for (const auto &call : calls) {
        EXPECT_EQ (1, call->terminals.load ()) << call->tag;
        EXPECT_EQ (outcome_t::other, call->outcome.load ()) << call->tag;
        EXPECT_TRUE (!link->tracks_messages () || call->released.load ()) << call->tag;
    }
    EXPECT_EQ (0u, link->pending ());
}

// Resubmission, cancellation, deadline and close run at the same time. What a
// resubmission still uses must outlive it, and nothing may outlive the link.
// Two rounds of three stop and close when the first resubmission went out, the others right
// after the resume. A round counts as met when a request went out while the stop or the close
// ended one that had time left. One round of three makes sure of that on any machine: the
// first resubmission holds the thread that runs them until another request has ended.
TEST_P (RequestWithdrawal, CloseDuringTheRacesEndsEachRequestOnce)
{
    const auto went_out = [] (const call_ptr &call) {
        const auto admitted = call->admitted->task ();
        return admitted.await_ready () && admitted.result ().has_value ();
    };
    const auto has_time_left = [] (int index) { return index % 2 == 0; };
    constexpr int rounds = 12;
    int met = 0;
    for (int round = 0; round < rounds; ++round) {
        if (round != 0)
            connect ();
        ASSERT_TRUE (link->block ()) << "round " << round;
        std::stop_source caller;
        std::vector<call_ptr> calls;
        {
            const fw::detail::ambient_context_scope_t scope (nullptr, nullptr, caller.get_token ());
            for (int index = 0; index < 6; ++index)
                calls.push_back (link->submit (
                  "closing-" + std::to_string (index) + ".",
                  has_time_left (index) ? long_timeout : std::chrono::milliseconds (1 + index)));
        }
        const auto one_was_cut = [&] {
            for (int index = 0; index < 6; ++index)
                if (has_time_left (index) && calls[index]->terminals.load () != 0
                    && !went_out (calls[index]))
                    return true;
            return false;
        };
        std::atomic_bool holds{round % 3 == 1};
        for (const auto &call : calls) {
            auto admitted = call->admitted->task ();
            fw::detail::observe_task_terminal (admitted, [&] (const fw::result_t<void> &result) {
                if (!result || !holds.exchange (false))
                    return;
                const auto limit = std::chrono::steady_clock::now () + step_limit;
                while (!one_was_cut () && std::chrono::steady_clock::now () < limit)
                    std::this_thread::yield ();
            });
        }
        std::chrono::steady_clock::time_point cut_at;
        std::latch threads (3);
        std::latch cut (1);
        std::atomic_bool pumping{true};
        std::thread pump ([&] {
            threads.arrive_and_wait ();
            while (pumping.load ()) {
                link->pump_source ();
                std::this_thread::yield ();
            }
        });
        std::thread stopper ([&] {
            threads.arrive_and_wait ();
            cut.wait ();
            while (std::chrono::steady_clock::now ()
                   < cut_at + std::chrono::microseconds ((round % 4) * 100))
                std::this_thread::yield ();
            caller.request_stop ();
        });
        threads.arrive_and_wait ();
        const auto stop_pump = [&] {
            pumping.store (false);
            if (pump.joinable ())
                pump.join ();
        };
        link->resume ();
        const bool after_the_first = round % 3 != 0;
        const auto first_limit = std::chrono::steady_clock::now () + step_limit;
        while (after_the_first && std::none_of (calls.begin (), calls.end (), went_out)
               && std::chrono::steady_clock::now () < first_limit)
            link->pump_target ();
        cut_at = std::chrono::steady_clock::now ();
        cut.count_down ();
        while (std::chrono::steady_clock::now ()
               < cut_at + std::chrono::microseconds ((round % 5) * 75))
            link->pump_target ();
        if (!link->closes_while_pumping ())
            stop_pump ();
        link->close_source ();
        stop_pump ();
        stopper.join ();
        const auto limit = std::chrono::steady_clock::now () + step_limit;
        while (!all_ended (calls) && std::chrono::steady_clock::now () < limit)
            std::this_thread::sleep_for (1ms);
        EXPECT_EQ (0u, link->pending ()) << "round " << round;
        const bool tracks_messages = link->tracks_messages ();
        link.reset ();
        bool sent = false;
        bool ended = false;
        for (int index = 0; index < 6; ++index) {
            const auto &call = calls[index];
            EXPECT_EQ (1, call->terminals.load ()) << "round " << round << ' ' << call->tag;
            EXPECT_TRUE (!tracks_messages || call->released.load ())
              << "round " << round << ' ' << call->tag;
            sent = sent || went_out (call);
            ended = ended || (has_time_left (index) && !went_out (call));
        }
        ASSERT_TRUE (!after_the_first || sent) << "nothing went out in round " << round;
        met += sent && ended;
    }
    std::printf ("[ WITHDRAWAL ] %s close rounds=%d met=%d\n", GetParam (), rounds, met);
    EXPECT_NE (0, met) << "no request ended beside a resubmission";
}

#ifdef ZLINK_TEST_ACCEPTED_REQUEST_HOOK
// The cancellation comes when the request already has to wait, but its submission has not
// returned yet and nobody can withdraw it. Its caller gets the result only after that.
TEST_P (RequestWithdrawal, CancelDuringTheSubmissionEndsAfterTheWithdrawal)
{
    ASSERT_TRUE (link->block ());
    std::stop_source caller;
    int ended_early = 0;
    call_ptr cancelled;
    {
        const fw::test::accepted_request_hook_t hook (
          [&] {
              std::thread ([&] { caller.request_stop (); }).join ();
              drain_completions ();
              ended_early = link->latest ().terminals.load ();
          },
          fw::test::accepted_request_hook_t::after_t::backpressured);
        const fw::detail::ambient_context_scope_t scope (nullptr, nullptr, caller.get_token ());
        cancelled = link->submit ("failed-0", long_timeout);
        ASSERT_TRUE (hook.ran ());
    }
    EXPECT_EQ (0, ended_early) << "the caller had its result while the request could still go out";
    ASSERT_TRUE (link->until ([&] { return cancelled->terminals.load () != 0; }));
    EXPECT_EQ (outcome_t::cancelled, cancelled->outcome.load ());
    const auto live = link->submit ("live", long_timeout);
    ASSERT_TRUE (live->waited);
    verify_only_live_requests_arrive ({cancelled}, live);
}

// The same with the deadline.
TEST_P (RequestWithdrawal, DeadlineDuringTheSubmissionEndsAfterTheWithdrawal)
{
    ASSERT_TRUE (link->block ());
    bool submitted = false;
    bool served = false;
    int ended_early = 0;
    call_ptr expired;
    // On a slow machine the deadline can pass before the submission starts. Try a longer one.
    for (auto timeout = 20ms; !submitted; timeout *= 2) {
        ASSERT_LT (timeout, step_limit);
        const fw::test::accepted_request_hook_t hook (
          [&] {
              std::this_thread::sleep_for (timeout);
              const auto limit = std::chrono::steady_clock::now () + step_limit;
              while (!(served = link->deadline_was_served ())
                     && std::chrono::steady_clock::now () < limit)
                  std::this_thread::sleep_for (1ms);
              drain_completions ();
              ended_early = link->latest ().terminals.load ();
          },
          fw::test::accepted_request_hook_t::after_t::backpressured);
        expired = link->submit_beside_deadlines ("failed-0", timeout);
        submitted = hook.ran ();
    }
    EXPECT_TRUE (served);
    EXPECT_EQ (0, ended_early) << "the caller had its result while the request could still go out";
    ASSERT_TRUE (link->until ([&] { return expired->terminals.load () != 0; }));
    EXPECT_EQ (outcome_t::timed_out, expired->outcome.load ());
    const auto live = link->submit ("live", long_timeout);
    ASSERT_TRUE (live->waited);
    verify_only_live_requests_arrive ({expired}, live);
}

// The cancellation comes after Core accepted the resubmission and before the binding knows it.
// The message goes out, and its reply meets a caller that already left.
TEST_P (RequestWithdrawal, ReplyToACancelledRequestThatWentOutIsDropped)
{
    ASSERT_TRUE (link->block ());
    std::stop_source caller;
    call_ptr cancelled;
    {
        const fw::detail::ambient_context_scope_t scope (nullptr, nullptr, caller.get_token ());
        cancelled = link->submit ("cancelled", long_timeout);
    }
    ASSERT_TRUE (cancelled->waited);
    const fw::test::accepted_request_hook_t hook (
      [&] { std::thread ([&] { caller.request_stop (); }).join (); });
    link->resume ();
    ASSERT_TRUE (link->until ([&] { return cancelled->terminals.load () != 0; }));
    EXPECT_TRUE (hook.ran ());

    // Replies keep their order, so the reply to the cancelled request came before this one.
    const auto marker = link->submit ("marker", long_timeout);
    ASSERT_TRUE (link->until ([&] { return marker->terminals.load () != 0; }));
    EXPECT_EQ (outcome_t::ok, marker->outcome.load ());
    EXPECT_EQ (1u, link->arrived ("cancelled"));
    EXPECT_EQ (outcome_t::cancelled, cancelled->outcome.load ());
    EXPECT_EQ (1, cancelled->terminals.load ());
    EXPECT_TRUE (link->until ([&] { return link->pending () == 0; }));
}
#endif

INSTANTIATE_TEST_SUITE_P (Transport,
                          RequestWithdrawal,
                          testing::Values ("ClientServer", "RouteMesh"),
                          [] (const testing::TestParamInfo<const char *> &info) {
                              return std::string (info.param);
                          });

// Whatever takes the terminal while a submission runs, the terminal is reported after the
// submission has ended and what it left waiting is withdrawn.
TEST (OperationSubmission, ATerminalTakenMeanwhileIsReportedAfterTheWithdrawal)
{
    using registry_t = foundation::operation_registry_t;
    using events_t = std::vector<std::string>;
    struct waiting_t final : foundation::waiting_submission_t
    {
        explicit waiting_t (events_t &events) : events (events) {}
        void withdraw (std::exception_ptr) noexcept override { events.push_back ("withdraw"); }
        events_t &events;
    };
    struct case_t
    {
        const char *name;
        std::function<bool (registry_t &, registry_t::clock_t::time_point)> take;
        events_t expected;
    };
    const foundation::call_id_t id{0, 1};
    const std::vector<std::uint8_t> target{'n'};
    const case_t cases[] = {
      {"cancel",
       [&] (auto &registry, auto) { return registry.cancel (id); },
       {"withdraw", "terminal"}},
      {"deadline",
       [&] (auto &registry, auto deadline) {
           return registry.expire (deadline).result ().value () == 1;
       },
       {"withdraw", "terminal"}},
      {"target failure",
       [&] (auto &registry, auto) {
           return registry.fail_target (target, foundation::operation_terminal_t::route_unavailable)
                  == 1;
       },
       {"withdraw", "terminal"}},
      {"reply", [&] (auto &registry, auto) { return registry.complete (id, {}); }, {"terminal"}},
      {"unregister", [&] (auto &registry, auto) { return registry.unregister (id); }, {}},
    };
    fw::completion_owner_t completions;
    for (const auto &selected : cases) {
        SCOPED_TRACE (selected.name);
        // Each drain orders the dispatcher's writes before the reads that follow it.
        events_t events;
        registry_t registry;
        const auto deadline = registry_t::clock_t::now () + 1h;
        foundation::operation_submission_t submission;
        ASSERT_TRUE (registry.register_operation (
          id, deadline, [&] (auto, auto) { events.push_back ("terminal"); }, target, {}, {}, {},
          &submission));
        ASSERT_TRUE (submission);
        ASSERT_TRUE (selected.take (registry, deadline));
        EXPECT_FALSE (registry.begin_submission (id));
        drain_completions ();
        EXPECT_EQ (events_t{}, events);
        submission.end (std::make_unique<waiting_t> (events));
        drain_completions ();
        EXPECT_EQ (selected.expected, events);
    }
}

struct probe_admission_state_t final : zlink::detail::async_result_state_t<void>
{
    explicit probe_admission_state_t (std::vector<std::string> &events) : events (events) {}

    bool ready () const noexcept override { return is_ready; }
    bool suspend (std::coroutine_handle<> continuation_,
                  zlink::detail::async_continuation_scheduler_t scheduler_) override
    {
        continuation = continuation_;
        scheduler = std::move (scheduler_);
        ++suspend_calls;
        if (on_suspend)
            return on_suspend (*this);
        return suspend_result;
    }
    void take () override { ++taken; }
    void detach () noexcept override { ++detached; }
    void abandon (std::coroutine_handle<>) noexcept override
    {
        ++abandoned;
        events.push_back ("admitted-abandon");
    }

    std::vector<std::string> &events;
    bool is_ready = false;
    bool suspend_result = true;
    int suspend_calls = 0;
    int taken = 0;
    int detached = 0;
    int abandoned = 0;
    std::coroutine_handle<> continuation{};
    zlink::detail::async_continuation_scheduler_t scheduler;
    std::function<bool (probe_admission_state_t &)> on_suspend;
};

struct probe_reply_state_t final
    : zlink::detail::async_result_state_t<std::vector<zlink::message_t>>
{
    explicit probe_reply_state_t (std::vector<std::string> &events) : events (events) {}

    bool ready () const noexcept override { return is_ready; }
    bool suspend (std::coroutine_handle<>, zlink::detail::async_continuation_scheduler_t) override
    {
        return false;
    }
    std::vector<zlink::message_t> take () override
    {
        ++taken;
        return {};
    }
    void detach () noexcept override
    {
        ++detached;
        events.push_back ("reply-detach");
    }
    void abandon (std::coroutine_handle<>) noexcept override { ++abandoned; }

    std::vector<std::string> &events;
    bool is_ready = true;
    int taken = 0;
    int detached = 0;
    int abandoned = 0;
};

TEST (RequestWithdrawalProbe, WithdrawWithoutAWaitingObserverDoesNothing)
{
    backend::request_withdrawal_t withdrawal;
    withdrawal.withdraw (fw::detail::make_cancellation_exception ("nothing waits"));
    EXPECT_FALSE (withdrawal.withdrawn ());
}

// The admission can end without a suspended observer in three ways. The reply then decides
// the result, and neither a withdrawal nor a late wake touches the finished observer.
TEST (RequestWithdrawalProbe, ObserverThatDidNotSuspendHasNothingToWithdraw)
{
    enum class admission_t
    {
        ready,
        ends_before_suspension,
        suspension_throws
    };
    for (const auto mode : {admission_t::ready, admission_t::ends_before_suspension,
                            admission_t::suspension_throws}) {
        SCOPED_TRACE (static_cast<int> (mode));
        std::vector<std::string> events;
        auto admission = std::make_shared<probe_admission_state_t> (events);
        auto reply = std::make_shared<probe_reply_state_t> (events);
        auto withdrawal = std::make_shared<backend::request_withdrawal_t> ();
        const bool admitted = mode != admission_t::suspension_throws;
        int on_admitted = 0;
        int finished = 0;
        bool ok = false;
        admission->is_ready = mode == admission_t::ready;
        admission->on_suspend = [&] (probe_admission_state_t &) -> bool {
            if (!admitted)
                throw std::logic_error ("the admission has a consumer");
            return false;
        };

        backend::request_submission_stages_t stages{
          zlink::detail::async_result_access_t::make<void> (admission),
          zlink::detail::async_result_access_t::make<std::vector<zlink::message_t>> (reply)};
        backend::observe_request_completion (
          std::move (stages),
          [&] (fw::result_t<backend::raw_request_completion_t> result) {
              ++finished;
              ok = result && result.value ().terminal == zlink::request_result_t::ok;
          },
          {}, {}, {}, {},
          backend::request_waiting_t{withdrawal, [&] () noexcept { ++on_admitted; }});

        EXPECT_EQ (mode == admission_t::ready ? 0 : 1, admission->suspend_calls);
        EXPECT_EQ (1, finished);
        EXPECT_EQ (admitted, ok);
        EXPECT_EQ (admitted ? 1 : 0, on_admitted);
        withdrawal->withdraw (fw::detail::make_cancellation_exception ("nothing waits"));
        EXPECT_FALSE (withdrawal->withdrawn ());
        bool resumed = false;
        if (admission->scheduler)
            admission->scheduler ([&] { resumed = true; });
        EXPECT_FALSE (resumed);
        EXPECT_EQ (1, finished);
    }
}

TEST (RequestWithdrawalProbe, WakeWinsAndCompletesInlineDuringSuspend)
{
    std::vector<std::string> events;
    auto admission = std::make_shared<probe_admission_state_t> (events);
    auto reply = std::make_shared<probe_reply_state_t> (events);
    auto withdrawal = std::make_shared<backend::request_withdrawal_t> ();
    int on_admitted = 0;
    int finished = 0;
    bool ok = false;
    bool resumed = false;

    admission->on_suspend = [&] (probe_admission_state_t &state) {
        // Wake and finish the coroutine inline before await_suspend returns true.
        state.scheduler ([&] {
            resumed = true;
            state.continuation.resume ();
        });
        return true;
    };

    backend::request_submission_stages_t stages{
      zlink::detail::async_result_access_t::make<void> (admission),
      zlink::detail::async_result_access_t::make<std::vector<zlink::message_t>> (reply)};
    backend::observe_request_completion (
      std::move (stages),
      [&] (fw::result_t<backend::raw_request_completion_t> result) {
          ++finished;
          ok = result && result.value ().terminal == zlink::request_result_t::ok;
      },
      {}, {}, {}, {}, backend::request_waiting_t{withdrawal, [&] () noexcept { ++on_admitted; }});

    withdrawal->withdraw (fw::detail::make_cancellation_exception ("too late"));
    EXPECT_TRUE (resumed);
    EXPECT_EQ (0, admission->abandoned);
    EXPECT_EQ (1, admission->taken);
    EXPECT_EQ (1, reply->taken);
    EXPECT_EQ (1, on_admitted);
    EXPECT_EQ (1, finished);
    EXPECT_TRUE (ok);
    EXPECT_FALSE (withdrawal->withdrawn ());
}

TEST (RequestWithdrawalProbe, WaitingWithdrawDropsBothStagesBeforeFinishAndIgnoresLateWake)
{
    std::vector<std::string> events;
    auto admission = std::make_shared<probe_admission_state_t> (events);
    auto reply = std::make_shared<probe_reply_state_t> (events);
    auto withdrawal = std::make_shared<backend::request_withdrawal_t> ();
    int on_admitted = 0;
    int finished = 0;
    bool saw_cancelled = false;

    backend::request_submission_stages_t stages{
      zlink::detail::async_result_access_t::make<void> (admission),
      zlink::detail::async_result_access_t::make<std::vector<zlink::message_t>> (reply)};
    backend::observe_request_completion (
      std::move (stages),
      [&] (fw::result_t<backend::raw_request_completion_t> result) {
          events.push_back ("finish");
          ++finished;
          if (!result) {
              try {
                  std::rethrow_exception (result.exception ());
              }
              catch (const std::exception &error) {
                  saw_cancelled = fw::detail::is_cancellation_exception (error);
              }
          }
      },
      {}, {}, {}, {}, backend::request_waiting_t{withdrawal, [&] () noexcept { ++on_admitted; }});

    ASSERT_EQ (0, finished);
    withdrawal->withdraw (fw::detail::make_cancellation_exception ("cancelled while waiting"));
    EXPECT_EQ (1, admission->abandoned);
    EXPECT_EQ (1, reply->detached);
    EXPECT_EQ (0, on_admitted);
    EXPECT_EQ (1, finished);
    EXPECT_TRUE (saw_cancelled);
    ASSERT_EQ (3u, events.size ());
    EXPECT_EQ ("admitted-abandon", events[0]);
    EXPECT_EQ ("reply-detach", events[1]);
    EXPECT_EQ ("finish", events[2]);

    bool resumed = false;
    admission->scheduler ([&] { resumed = true; });
    EXPECT_FALSE (resumed);
    withdrawal->withdraw (fw::detail::make_cancellation_exception ("duplicate"));
    EXPECT_EQ (1, finished);
}
}
