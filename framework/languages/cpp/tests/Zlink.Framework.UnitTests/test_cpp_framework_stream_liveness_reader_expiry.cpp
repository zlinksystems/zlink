/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/stream_liveness_fixture.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"

#include <future>

namespace
{
using namespace stream_liveness_test;

void check_reader_expiry (std::string_view transport, std::string_view frame_kind)
{
    const bool partial = frame_kind.starts_with ("partial");
    const bool check_available = frame_kind.ends_with ("-available");
    const bool delay_message_read = frame_kind == "complete-delayed-read";
    constexpr auto prefix_size = ping_only_client_t::prefix_size;
    with_stream_host (
      transport, 0ms,
      [&] (auto &host, const auto &runtime, const auto &endpoint, auto &, auto &, auto &) {
          auto paused = std::make_shared<std::promise<std::weak_ptr<tcp::socket>>> ();
          std::promise<void> release;
          const auto reader_released = release.get_future ().share ();
          auto reader_paused = paused->get_future ();
          struct reader_guard_t
          {
              std::promise<void> &release;
              ~reader_guard_t ()
              {
                  // Release the reader before the fixture stops its host.
                  if (pending)
                      release.set_value ();
              }
              bool pending = true;
          } reader_guard{release};
          auto checking_header = std::make_shared<std::promise<std::size_t>> ();
          auto header_remaining = checking_header->get_future ();
          std::promise<void> release_check;
          const auto check_released = release_check.get_future ().share ();
          reader_guard_t check_guard{release_check};
          rt::stream_host_shutdown_test_hooks_t hooks;
          hooks.registered = [paused, reader_released] (auto, auto connection) {
              paused->set_value (connection.socket);
              reader_released.wait ();
          };
          hooks.before_tcp_read_expiry_check =
            [checking_header, check_released, check_available] (std::size_t remaining) mutable {
                if (check_available && checking_header && remaining > prefix_size) {
                    checking_header->set_value (remaining);
                    checking_header.reset ();
                    check_released.wait ();
                }
            };
          std::future<void> message_read_delayed;
          if (delay_message_read) {
              auto delayed = std::make_shared<std::promise<void>> ();
              message_read_delayed = delayed->get_future ();
              hooks.before_websocket_message_read = [delayed] {
                  std::this_thread::sleep_for (rt::dispatch_limits::receive_batch_time + 1ms);
                  delayed->set_value ();
              };
          }
          rt::stream_host_service_test_access_t::observe_shutdown (host, std::move (hooks));

          ping_only_client_t client (endpoint, runtime);
          require (reader_paused.wait_for (5s) == std::future_status::ready,
                   "Reader did not reach the registered hook");
          const auto deadline = steady_clock::now () + receive_timeout;
          const auto &peer = client.observation ();
          if (check_available)
              client.send_ping_bytes (0, prefix_size);
          else
              client.send_ping (partial);
          while (!peer.writes && !peer.write_error && steady_clock::now () < deadline)
              client.advance ();
          require (peer.writes == 1 && !peer.pongs && !peer.closing,
                   "Ping bytes were not written while the reader was paused");

          // The timer was armed before the registered hook. Releasing after the
          // full timeout puts both the timer and the prewritten bytes in scope.
          std::this_thread::sleep_until (deadline);
          release.set_value ();
          reader_guard.pending = false;
          const auto result_deadline = steady_clock::now () + 5s;
          if (check_available) {
              require (header_remaining.wait_until (result_deadline) == std::future_status::ready,
                       "Reader did not reach the TCP header expiry check");
              const auto remaining = header_remaining.get ();
              require (remaining == client.ping_size () - prefix_size,
                       "The header read must be pending before its bytes are sent");
              const auto supplied = remaining - (partial ? 1 : 0);
              client.send_ping_bytes (prefix_size, supplied);
              while (peer.writes < 2 && !peer.write_error && steady_clock::now () < result_deadline)
                  client.advance ();
              const auto socket = reader_paused.get ().lock ();
              require (peer.writes == 2 && socket && socket->available () == supplied,
                       "The server socket did not hold the exact test byte count");
              release_check.set_value ();
              check_guard.pending = false;
          }
          while (!peer.pongs && !peer.reason && !peer.closed
                 && steady_clock::now () < result_deadline)
              client.advance ();
          if (delay_message_read) {
              require (message_read_delayed.wait_for (0ms) == std::future_status::ready,
                       "The WebSocket reader did not pause between reads");
              const auto observe_until = steady_clock::now () + observation_after_release;
              while (!peer.reason && !peer.closed && steady_clock::now () < observe_until)
                  client.advance ();
          }
          std::cout << transport << ' ' << frame_kind << " pongs=" << peer.pongs << " close_reason="
                    << (peer.reason == fw::stream_close_reason_t::heartbeat_timeout
                          ? "HeartbeatTimeout"
                        : peer.reason ? "unexpected"
                                      : "none")
                    << std::endl;
          if (partial)
              require (peer.pongs == 0
                         && peer.reason == fw::stream_close_reason_t::heartbeat_timeout,
                       "Partial ping must still expire with HeartbeatTimeout");
          else
              require (peer.pongs == 1 && !peer.reason && !peer.closed,
                       "A complete ping ready before expiry must get a pong");
      });
}
}

int main (int argc, char **argv)
{
    try {
        const fw::completion_owner_t completion_owner;
        detail::configure_stream_dispatch_executor ();
        struct dispatch_executor_guard_t
        {
            ~dispatch_executor_guard_t () { detail::shutdown_stream_dispatch_executor (); }
        } dispatch_executor_guard;
        require (argc == 3, "Expected a transport and a frame kind");
        const std::string_view transport = argv[1];
        const std::string_view frame_kind = argv[2];
        require (
          frame_kind == "complete" || frame_kind == "partial"
            || (transport == "websocket" && frame_kind == "complete-delayed-read")
            || (transport == "tcp"
                && (frame_kind == "complete-available" || frame_kind == "partial-available")),
          "Invalid frame kind for the selected transport");
        check_reader_expiry (transport, frame_kind);
        return 0;
    }
    catch (const std::exception &error) {
        std::cerr << "FAIL " << error.what () << std::endl;
        return 1;
    }
}
