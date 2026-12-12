/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/reply_failure_fixture.hpp"
#include <service_wire_constants.hpp>
#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"

#include <zlink.hpp>

#include <chrono>
#include <cerrno>
#include <iostream>
#include <utility>
#include <type_traits>

namespace backend = zlink::framework::detail::backend;
namespace messaging = zlink::framework::runtime::messaging;

static_assert (
  std::is_same_v<decltype (backend::raw_request_completion_t::terminal), zlink::request_result_t>);

int main ()
{
    zlink::framework::completion_owner_t completion_owner;
    const zlink::submit_error_t capacity_refusal (zlink::submit_result_t::backpressured, EAGAIN);
    for (const bool completion_failure : {false, true}) {
        const auto capacity_error = messaging::map_request_result_exception (
          messaging::map_submit_request_result (capacity_refusal.result (), completion_failure),
          "request");
        if (capacity_error.kind () != zlink::framework::framework_error_kind_t::unavailable
            || std::string (capacity_error.what ()).find ("submission capacity is unavailable")
                 == std::string::npos) {
            std::cerr << "tokenless capacity refusal lost its cause: " << capacity_error.what ()
                      << '\n';
            return 1;
        }
    }
    if (messaging::map_submit_completion_result (zlink::submit_result_t::not_found)
          != zlink::submit_result_t::not_connected
        || messaging::map_submit_result_exception (zlink::submit_result_t::not_found, "initial")
               .kind ()
             != zlink::framework::framework_error_kind_t::not_found
        || messaging::map_submit_result_exception (
             messaging::map_submit_completion_result (zlink::submit_result_t::not_found), "pending")
               .kind ()
             != zlink::framework::framework_error_kind_t::unavailable) {
        std::cerr << "route removal lost its admission phase\n";
        return 1;
    }
    using namespace std::chrono_literals;
    using zlink::framework::framework_error_kind_t;
    constexpr auto request_timeout = 25ms;
    zlink::context_t context;
    zlink::dealer_socket_t socket (context);
    socket.options ().linger (0ms);
    backend::raw_dealer_port_t port (socket);
    context.shutdown ();
    auto request = port.request (backend::raw_message_t{{'r', 'e', 'q'}}, request_timeout);
    if (!request.await_ready ()) {
        std::cerr << "request did not settle synchronously\n";
        return 1;
    }
    const auto &settled = request.result ();
    if (!settled) {
        std::cerr << "terminated DEALER request lost typed Terminated: kind="
                  << static_cast<int> (settled.error_kind ()) << '\n';
        return 1;
    }
    const auto &completion = settled.value ();
    if (completion.terminal != zlink::request_result_t::terminated || !completion.failure
        || completion.failure->phase != backend::raw_request_failure_phase_t::initial_admission
        || completion.failure->submit_result != zlink::submit_result_t::terminated
        || messaging::map_submit_result_exception (*completion.failure->submit_result,
                                                   "DEALER request")
               .kind ()
             != framework_error_kind_t::shutting_down) {
        std::cerr << "DEALER completion did not preserve typed shutdown failure\n";
        return 1;
    }
    port.close ();

    zlink::context_t invalid_context;
    zlink::dealer_socket_t invalid_socket (invalid_context);
    invalid_socket.options ().linger (0ms);
    backend::raw_dealer_port_t invalid_port (invalid_socket);
    invalid_socket.close ();
    auto invalid_request = invalid_port.request (backend::raw_message_t{{'r'}}, request_timeout);
    if (!invalid_request.await_ready () || !invalid_request.result ()
        || !invalid_request.result ().value ().failure) {
        std::cerr << "closed DEALER did not retain its typed caller failure\n";
        return 1;
    }
    const auto &invalid_completion = invalid_request.result ().value ();
    const auto user_spot_kind =
      zlink::framework::runtime::user_spot_terminal::map_user_spot_operation_failure (
        zlink::framework::runtime::foundation::operation_terminal_t::completed,
        {1, messaging::wire_terminal_result (invalid_completion.terminal),
         static_cast<std::uint32_t> (
           zlink::framework::runtime::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED)},
        true);
    // A closed socket refuses new submits as TERMINATED (binding README
    // "close 된 후"); the Framework reports that as ShuttingDown.
    if (invalid_completion.failure->submit_result != zlink::submit_result_t::terminated
        || user_spot_kind != framework_error_kind_t::shutting_down) {
        std::cerr << "User Spot lost closed-socket shutdown failure: kind="
                  << static_cast<int> (user_spot_kind) << '\n';
        return 1;
    }
    invalid_port.close ();

    for (const auto &[result, expected] :
         {std::pair{zlink::submit_result_t::not_admitted, framework_error_kind_t::rejected},
          std::pair{zlink::submit_result_t::invalid_argument,
                    framework_error_kind_t::invalid_operation},
          std::pair{zlink::submit_result_t::invalid_handle,
                    framework_error_kind_t::invalid_operation},
          std::pair{zlink::submit_result_t::invalid_state,
                    framework_error_kind_t::invalid_operation},
          std::pair{zlink::submit_result_t::thread_violation,
                    framework_error_kind_t::invalid_operation},
          std::pair{zlink::submit_result_t::terminated, framework_error_kind_t::shutting_down},
          std::pair{zlink::submit_result_t::not_found, framework_error_kind_t::not_found}}) {
        if (messaging::map_submit_result_exception (result, "typed submit").kind () != expected) {
            std::cerr << "typed submit kind mismatch for result " << static_cast<int> (result)
                      << '\n';
            return 1;
        }
    }
    namespace protocol = zlink::framework::runtime::protocol;
    const messaging::request_failure_mapper_t request_mapper;
    for (const auto &[terminal, expected_code, legacy_code] :
         {std::tuple{zlink::request_result_t::not_found,
                     protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND, 14},
          std::tuple{zlink::request_result_t::protocol_error,
                     protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR, 16},
          std::tuple{zlink::request_result_t::internal_error,
                     protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED, 17},
          std::tuple{zlink::request_result_t::rejected,
                     protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED, 15},
          std::tuple{zlink::request_result_t::invalid_argument,
                     protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED, 0}}) {
        const auto wire_terminal = messaging::wire_terminal_result (terminal);
        const auto code = request_mapper.reply_failure_code (wire_terminal);
        if (request_mapper.transport_terminal (terminal)) {
            std::cerr << "typed failure was collapsed into a transport terminal\n";
            return 1;
        }
        if (expected_code != protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED
            && (protocol::valid_terminal_failure (static_cast<std::uint32_t> (terminal),
                                                  protocol::framework_error_code::none)
                || zlink::framework::test::valid_service_reply_failure (
                  static_cast<protocol::pb::RequestTerminalResult> (wire_terminal)))) {
            std::cerr << "schema accepted a typed terminal without its required failure code\n";
            return 1;
        }
        if (code != static_cast<std::uint32_t> (expected_code)
            || !protocol::valid_terminal_failure (
              static_cast<std::uint32_t> (terminal),
              static_cast<protocol::framework_error_code> (legacy_code))
            || !zlink::framework::test::valid_service_reply_failure (
              static_cast<protocol::pb::RequestTerminalResult> (wire_terminal), expected_code)) {
            std::cerr << "typed terminal lost its schema failure code\n";
            return 1;
        }
    }
    for (const auto terminal : {zlink::request_result_t::conflict, zlink::request_result_t::busy,
                                zlink::request_result_t::backpressured}) {
        const backend::raw_request_completion_t completion{terminal, {}};
        if (request_mapper.transport_terminal (completion.terminal)
            != zlink::framework::runtime::foundation::operation_terminal_t::transport_failed) {
            std::cerr << "Unavailable terminal lost its transport meaning\n";
            return 1;
        }
    }
    std::cout << "PASS public DEALER typed shutdown failure and seven submit error kinds\n";
}
