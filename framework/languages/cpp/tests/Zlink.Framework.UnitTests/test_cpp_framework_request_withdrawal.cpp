/* SPDX-License-Identifier: Elastic-2.0 */

// A request that waits for admission leaves the sender when its deadline passes or its
// caller is cancelled. The peer receives a request that already failed only when the
// binding had started to resubmit it by then.

#include "accepted_request_hook.hpp"
#include "mailbox_claim_fixture.hpp"
#include "raw_mesh_node_owner_test_access.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/backend/raw_route_port.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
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
#include <memory>
#include <optional>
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

class link_t
{
  public:
    virtual ~link_t () = default;
    // Stops the peer's receive and leaves one one-way message waiting behind the pause.
    virtual bool block () = 0;
    virtual void resume () = 0;
    virtual call_ptr submit (std::string tag, std::chrono::milliseconds timeout) = 0;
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
        auto call = std::make_shared<call_t> ();
        call->tag = std::move (tag);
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
        fw::runtime::application_job_queue_configuration_t configuration;
        configuration.effective_max_queued_application_jobs = 1;
        configuration.pause_threshold_percent = 100;
        _jobs = std::make_shared<fw::runtime::application_job_queue_t> (configuration);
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
        _permit = _jobs->try_reserve_supply ();
        return _permit && send_behind_the_pause ([&] (std::string body) {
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
        auto call = std::make_shared<call_t> ();
        call->tag = std::move (tag);
        (void) _source->request_to_node (
          _target_rid, payload (wrap (call->tag)), timeout,
          [call] (foundation::operation_terminal_t terminal, auto) {
              call->finish (
                terminal == foundation::operation_terminal_t::completed   ? outcome_t::ok
                : terminal == foundation::operation_terminal_t::timed_out ? outcome_t::timed_out
                : terminal == foundation::operation_terminal_t::cancelled ? outcome_t::cancelled
                                                                          : outcome_t::other);
          },
          std::nullopt, call->admitted);
        call->observe_submission ();
        return call;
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
TEST_P (RequestWithdrawal, CloseDuringTheRacesEndsEachRequestOnce)
{
    const auto spin_until = [] (std::chrono::steady_clock::time_point at) {
        while (std::chrono::steady_clock::now () < at)
            std::this_thread::yield ();
    };
    for (int round = 0; round < 12; ++round) {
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
                  index % 2 == 0 ? long_timeout : std::chrono::milliseconds (1 + index)));
        }
        const auto resume_at = std::chrono::steady_clock::now () + 2ms;
        std::atomic_bool pumping{true};
        std::thread pump ([&] {
            while (pumping.load ()) {
                link->pump_source ();
                std::this_thread::yield ();
            }
        });
        std::thread stopper ([&] {
            spin_until (resume_at + std::chrono::microseconds ((round % 4) * 100));
            caller.request_stop ();
        });
        const auto stop_pump = [&] {
            pumping.store (false);
            if (pump.joinable ())
                pump.join ();
        };
        spin_until (resume_at);
        link->resume ();
        spin_until (resume_at + std::chrono::microseconds ((round % 3) * 150));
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
        for (const auto &call : calls) {
            EXPECT_EQ (1, call->terminals.load ()) << "round " << round << ' ' << call->tag;
            EXPECT_TRUE (!tracks_messages || call->released.load ())
              << "round " << round << ' ' << call->tag;
        }
    }
}

#ifdef ZLINK_TEST_ACCEPTED_REQUEST_HOOK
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
