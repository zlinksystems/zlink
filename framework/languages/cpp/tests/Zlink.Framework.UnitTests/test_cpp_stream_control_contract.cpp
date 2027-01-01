/* SPDX-License-Identifier: Elastic-2.0 */
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <future>
#if defined(__linux__)
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif
#include <zlink/framework.hpp>
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "../support/loopback_tcp_endpoint.hpp"
#include "../../connector/tests/control_frame_contract.hpp"

namespace fw = zlink::framework;
namespace wire = control_contract;
using namespace std::chrono_literals;

#if defined(__linux__)
class fifo_sink_t
{
  public:
    fifo_sink_t ()
    {
        char directory[] = "f5994-stream-XXXXXX";
        if (!::mkdtemp (directory))
            throw std::runtime_error ("could not create log test directory");
        _path = std::filesystem::path (directory) / "diagnostic.fifo";
        if (::mkfifo (_path.c_str (), 0600) != 0) {
            std::filesystem::remove (_path.parent_path ());
            throw std::runtime_error ("could not create log test FIFO");
        }
    }

    ~fifo_sink_t ()
    {
        if (_reader >= 0)
            ::close (_reader);
        std::error_code ignored;
        std::filesystem::remove_all (_path.parent_path (), ignored);
    }

    std::string path () const { return _path.string (); }

    bool open_reader ()
    {
        // The write end keeps this nonblocking reader open across file sink writes.
        _reader = ::open (_path.c_str (), O_RDWR | O_NONBLOCK);
        return _reader >= 0;
    }

    std::string read_line () const
    {
        char bytes[4096];
        const auto count = ::read (_reader, bytes, sizeof (bytes));
        return count > 0 ? std::string (bytes, static_cast<std::size_t> (count)) : std::string{};
    }

  private:
    std::filesystem::path _path;
    int _reader = -1;
};
#endif

class session_t final : public fw::packet_stream_session_t
{
  public:
    fw::task_completion_source_t<void> release;
    std::promise<void> entered;
    std::atomic_bool completed{false};

    std::function<fw::task_t<void> (fw::stream_t &)> on_connected_hook;

    fw::task_t<void> on_connected (fw::stream_t &stream) override
    {
        if (on_connected_hook)
            co_await on_connected_hook (stream);
        co_return;
    }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }
    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &) override
    {
        if (dispatch.packet_name == "control.hold") {
            entered.set_value ();
            co_await release.task ();
            completed.store (true);
        }
        co_await stream.write_packet (fw::message_t{}).packet_name ("control.barrier").async ();
    }
};

enum class slow_sink_t
{
    none,
    callback,
    file
};

int server_cases (bool debug,
                  bool core,
                  std::string_view closing_control = {},
                  slow_sink_t slow_sink = slow_sink_t::none)
{
    int failures = 0;
    auto check = [&] (bool ok, const char *label) {
        std::cout << label << ": " << (ok ? "PASS" : "FAIL") << '\n';
        failures += !ok;
    };
    auto observed = std::make_shared<fw::test::telemetry_observations_t<fw::log_record_t>> ();
    fw::logging_builder_t logs;
#if defined(__linux__)
    std::optional<fifo_sink_t> file;
    if (slow_sink == slow_sink_t::file) {
        file.emplace ();
        logs.use_rotating_file (file->path (), {.max_file_size = 0});
    }
#endif
    std::promise<void> release_callback;
    std::shared_future<void> callback_gate;
    if (slow_sink == slow_sink_t::callback)
        callback_gate = release_callback.get_future ().share ();
    logs.disable_record_capture ().use_callback_sink (
      [observed, callback_gate] (const auto &record) {
          if (callback_gate.valid ())
              callback_gate.wait ();
          observed->record (record);
      });
    if (debug)
        logs.set_min_level (fw::log_level_t::debug);
    auto builder = fw::test::runtime_failure_builder ();
    fw::dispatch_options_t dispatch;
    fw::detail::dispatch_options_access_t::set_logger (dispatch, logs.create_logger ("stream"));
    fw::detail::apply_dispatch_options (builder, dispatch);
    builder.stream ("controls").bind (fw::tests::loopback_tcp_any_port).register_session ("test");
    fw::service_collection_t services;
    services.add_singleton<fw::detail::actor_gateway_runtime_t> ();
    services.add_factory<fw::session_actor_manager_t> (
      [] (fw::service_provider_t &provider) {
          return std::make_unique<fw::session_actor_manager_t> (
            provider.get_required<fw::detail::actor_gateway_runtime_t> ().manager ());
      },
      fw::service_lifetime_t::scoped);
    fw::handler_registry_t handlers;
    fw::serializer_registry_t serializers;
    std::shared_ptr<fw::detail::mesh_node_runtime_t> mesh;
    if (core) {
        fw::detail::zlink_builder_access_t::bind_shared_core_context (
          builder, std::make_shared<zlink::context_t> ());
        fw::zlink_framework_options_t options (services, handlers, serializers, builder);
        options.add_route_mesh ("control-mesh")
          .set_routing_id (zlink::routing_id_t::from ("control-node"))
          .listen (fw::tests::loopback_tcp_any_port);
        options.apply ();
        for (const auto &registration : fw::detail::mesh_node_runtime_t::registrations (builder))
            registration->core_context =
              fw::detail::zlink_builder_access_t::shared_core_context (builder);
        mesh = fw::detail::mesh_node_runtime_t::from (builder, "control-mesh");
        mesh->bind_serializers (serializers);
        mesh->start ().result ().value ();
    }
    fw::detail::bind_stream_serializers (builder, serializers);
    auto runtime = fw::detail::stream_runtime_t::from (builder);
    auto provider = services.build_provider ();
    session_t session;
    if (!closing_control.empty ()) {
        session.on_connected_hook = [&session] (fw::stream_t &stream) -> fw::task_t<void> {
            co_await stream.close ();
            session.entered.set_value ();
            co_await session.release.task ();
            session.completed.store (true);
        };
    }
    auto listeners = std::make_shared<fw::runtime::listener_status_registry_t> ();
    auto jobs = std::make_shared<fw::runtime::application_job_queue_t> (
      fw::runtime::application_job_queue_configuration_t{});
    fw::runtime::stream_host_service_t host (
      std::make_shared<fw::runtime::runtime_failure_collector_t> (), runtime, runtime.snapshots (),
      {{"test",
        [&] (fw::service_provider_t &) -> fw::packet_stream_session_t & { return session; }}},
      std::chrono::milliseconds (30000), {mesh}, {}, listeners, jobs);
    host.bind_monitoring (fw::test::runtime_failure_monitoring ());
    host.start (provider).result ().value ();
    const auto endpoint =
      fw::tests::listener_endpoint (*listeners, fw::listener_kind_t::stream, "controls");
    wire::asio::io_context io;
    const wire::tcp::endpoint address (wire::asio::ip::address_v4::loopback (),
                                       fw::tests::endpoint_port (endpoint));
    if (slow_sink != slow_sink_t::none) {
        // Destroying this promise also releases the callback before host teardown.
        auto release = std::move (release_callback);
        wire::tcp::socket peer (io);
        peer.connect (address);
        const auto ping = wire::frame ("$zlink.heartbeat.ping", {255, 1, 2});
        wire::asio::write (peer, wire::asio::buffer (ping));
        const auto pong = wire::read_server_frame (peer);
        if (pong.first)
            std::cout << "pong read error=" << pong.first.message () << '\n';
        check (!pong.first && pong.second == wire::frame ("$zlink.heartbeat.pong"),
               "diagnostic ping receives an empty pong before the sink is released");
        check (observed->snapshot ().empty (), "sink delivery is still pending before release");
        // Release the sink after the read attempt so a missing pong also allows teardown.
        release.set_value ();
#if defined(__linux__)
        if (file)
            check (file->open_reader (), "test opens the FIFO reader after the pong read");
#endif
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        {
            std::unique_lock lock (observed->mutex);
            check (observed->changed.wait_until (lock, deadline,
                                                 [&] { return !observed->events.empty (); }),
                   "sink delivers the diagnostic after release");
        }
        fw::test::acknowledge_delivery (deadline);
        const auto records = observed->snapshot ();
        check (records.size () == 1 && records.front ().message == "Ignored STREAM control",
               "sink delivers exactly one Ignored STREAM control diagnostic");
#if defined(__linux__)
        if (file)
            check (file->read_line ().find ("Ignored STREAM control") != std::string::npos,
                   "file sink writes the STREAM diagnostic");
#endif
        host.stop ();
        return failures;
    }
    if (!closing_control.empty ()) {
        wire::tcp::socket peer (io);
        auto entered = session.entered.get_future ();
        peer.connect (address);
        check (entered.wait_for (std::chrono::seconds (5)) == std::future_status::ready,
               "public close returns before the control write");
        const auto control = wire::frame (std::string (closing_control));
        boost::system::error_code write_error;
        wire::asio::write (peer, wire::asio::buffer (control), write_error);
        check (!write_error || write_error == wire::asio::error::broken_pipe
                 || write_error == wire::asio::error::connection_reset,
               "control write succeeds or encounters peer shutdown");

        // The reader may process one ping before submitting the disconnect.
        // Require the complete response, if any, and closure within one deadline.
        const auto pong = wire::frame ("$zlink.heartbeat.pong");
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        std::size_t received = 0;
        std::array<std::uint8_t, 1> byte{};
        boost::system::error_code error;
        while (!(error = wire::read_exact (peer, wire::asio::buffer (byte), deadline))) {
            if (closing_control != "$zlink.heartbeat.ping" || received >= pong.size ()
                || byte[0] != pong[received]) {
                check (false, "only one empty pong is allowed in response to ping");
                break;
            }
            ++received;
        }
        check (received == 0 || received == pong.size (), "control response is complete");
        check (error == wire::asio::error::eof || error == wire::asio::error::connection_reset,
               "public close disconnects the peer while the callback is held");
        check (!session.completed.load (), "connected callback remains held through control");
        session.release.complete (fw::result_t<void>::success ());
        host.stop ();
        if (mesh)
            mesh->stop ();
        return failures;
    }
    {
        wire::tcp::socket peer (io);
        peer.connect (address);
        const auto ping = wire::frame ("$zlink.heartbeat.ping");
        wire::asio::write (peer, wire::asio::buffer (ping));
        const auto pong = wire::read_server_frame (peer);
        check (!pong.first && pong.second == wire::frame ("$zlink.heartbeat.pong"),
               "issue4345 first control replies without an application packet");
    }
    for (const auto *state : {"absent", "pre-ready"}) {
        for (const auto *name : {"$zlink.heartbeat.ping", "$zlink.actor.bound",
                                 "$zlink.actor.unbound", "unknown.control"})
            std::cout
              << "issue4345 session " << state << " control " << name
              << ": SKIP (wire and existing host test access cannot fix Core registry state)\n";
    }
    {
        wire::tcp::socket peer (io);
        peer.connect (address);
        std::vector<std::uint8_t> batch;
        for (int i = 0; i < 1000; ++i) {
            auto bytes = wire::frame ("$zlink.future", {255, 1, 2});
            batch.insert (batch.end (), bytes.begin (), bytes.end ());
        }
        for (const auto &bytes :
             {wire::frame ("$zlink.heartbeat.pong", {1, 2, 3}), wire::barrier ()})
            batch.insert (batch.end (), bytes.begin (), bytes.end ());
        wire::asio::write (peer, wire::asio::buffer (batch));
        const auto ignored = wire::read_server_frame (peer);
        check (!ignored.first && ignored.second == wire::barrier (),
               "server ignores unknown control and nonempty pong without a reply");
        batch = wire::frame ("$zlink.heartbeat.ping", {255, 1, 2});
        const auto after = wire::barrier ();
        batch.insert (batch.end (), after.begin (), after.end ());
        wire::asio::write (peer, wire::asio::buffer (batch));
        const auto pong = wire::read_server_frame (peer);
        check (!pong.first && pong.second == wire::frame ("$zlink.heartbeat.pong"),
               "server unknown ping version returns empty pong");
        const auto response = wire::read_server_frame (peer);
        check (!response.first && response.second == wire::barrier (),
               "server unknown ping produces exactly one pong");
        if (debug)
            fw::test::acknowledge_delivery (std::chrono::steady_clock::now () + 5s);
        const auto records = observed->snapshot ();
        if (records.size () != (debug ? 1002u : 0u)) {
            std::cout << "server captured records=" << records.size () << '\n';
            for (std::size_t i = 0; i < std::min<std::size_t> (records.size (), 3); ++i) {
                std::cout << "record level=" << static_cast<int> (records[i].level)
                          << " message=" << records[i].message << '\n';
                for (const auto &field : records[i].fields)
                    std::cout << field.key << '=' << field.value << '\n';
            }
        }
        check (records.size () == (debug ? 1002u : 0u), debug
                                                          ? "server debug control record count"
                                                          : "server default 1000 frames zero logs");
        if (debug) {
            bool fields = records.size () == 1002;
            for (const auto &record : records) {
                bool name = false, size = false, rid = false;
                for (const auto &field : record.fields) {
                    name |= field.key == "control_name" && field.value.starts_with ("$zlink.");
                    size |= field.key == "payload_bytes" && field.value == "3";
                    rid |= field.key == "peer_session_rid" && !field.value.empty ();
                }
                fields &= record.level == fw::log_level_t::debug && name && size && rid;
            }
            check (fields, "server debug records name length and peer RID");
        }
    }
    {
        wire::tcp::socket peer (io);
        peer.connect (address);
        wire::sc::detail::stream_header_t held;
        held.kind = wire::sc::message_kind_t::send;
        held.codec = wire::sc::codec_t::raw;
        held.name = "control.hold";
        const auto bytes = wire::sc::detail::frame_codec_t::encode (
                             wire::sc::detail::header_codec_t{}.encode (held).value (), {})
                             .value ();
        auto entered = session.entered.get_future ();
        wire::asio::write (peer, wire::asio::buffer (bytes));
        check (entered.wait_for (std::chrono::seconds (5)) == std::future_status::ready,
               "application handler entered its held turn");
        const auto ping = wire::frame ("$zlink.heartbeat.ping");
        wire::asio::write (peer, wire::asio::buffer (ping));
        const auto pong = wire::read_server_frame (peer);
        check (!pong.first && pong.second == wire::frame ("$zlink.heartbeat.pong"),
               "control replies before application handler completion");
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
        while (jobs->snapshot ().reserved_supply_permits != 0
               && std::chrono::steady_clock::now () < deadline)
            std::this_thread::yield ();
        check (jobs->snapshot ().reserved_supply_permits == 0,
               "control returns ingress permit before application handler completion");
        check (jobs->snapshot ().queued_application_jobs == 0 && !session.completed.load (),
               "application turn remains pending after control terminal");
        session.release.complete (fw::result_t<void>::success ());
        const auto reply = wire::read_server_frame (peer);
        check (!reply.first && reply.second == wire::barrier () && session.completed.load (),
               "application turn completes after fixture release");
    }
    if (!debug) {
        for (const auto &name : {"future", "session-closing", "$zlink.actor.bound",
                                 "$zlink.actor.unbound", "$zlink.future"}) {
            wire::tcp::socket peer (io);
            peer.connect (address);
            auto bytes = wire::frame (name, {1, 0}, std::string_view (name) == "$zlink.future");
            const auto ping = wire::frame ("$zlink.heartbeat.ping");
            bytes.insert (bytes.end (), ping.begin (), ping.end ());
            wire::asio::write (peer, wire::asio::buffer (bytes));
            std::array<std::uint8_t, 1> response{};
            const auto error = wire::read_exact (peer, wire::asio::buffer (response));
            check (error == wire::asio::error::eof || error == wire::asio::error::connection_reset,
                   name);
        }
    }
    host.stop ();
    if (mesh)
        mesh->stop ();
    return failures;
}

int main (int argc, char **argv)
{
    fw::completion_owner_t completion_owner;
    struct executor_t
    {
        executor_t () { fw::detail::configure_stream_dispatch_executor (); }
        ~executor_t () { fw::detail::shutdown_stream_dispatch_executor (); }
    } executor;
    if (!wire::server_peer_heartbeat_contract ()) {
        std::cerr << "raw peer must answer periodic and unknown-version server pings\n";
        return 1;
    }
    const std::string mode = argc > 1 ? argv[1] : "server";
    if (mode == "debug")
        return server_cases (true, false) != 0;
    if (mode == "slow-callback")
        return server_cases (true, false, {}, slow_sink_t::callback) != 0;
#if defined(__linux__)
    if (mode == "slow-file")
        return server_cases (true, false, {}, slow_sink_t::file) != 0;
#endif
    if (mode.starts_with ("closing:"))
        return server_cases (false, true, std::string_view (mode).substr (8)) ? 1 : 0;
    if (mode == "connector")
        return wire::connector_cases ([] (const wire::sc::connector_options_t &options, auto test) {
            auto connector = wire::sc::connector_factory_t::create (options);
            test (connector);
        })
                 ? 1
                 : 0;
    return server_cases (false, mode == "server-core") ? 1 : 0;
}
