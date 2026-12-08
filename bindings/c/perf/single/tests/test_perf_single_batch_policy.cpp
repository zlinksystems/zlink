/* SPDX-License-Identifier: MPL-2.0 */

#include "../common/perf_single_reqrep.hpp"

#include <sstream>

namespace
{
using namespace perf_single;

void check (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}

void check_defaults ()
{
    const size_t sizes[] = {64, 256, 1024, 4096, 16384, 65536};
    const size_t one_way[] = {1024, 1024, 1024, 1024, 256, 64};
    const size_t reqrep[] = {1024, 1024, 1024, 466, 7, 1};
    for (size_t i = 0; i < sizeof (sizes) / sizeof (sizes[0]); ++i) {
        check (one_way_batch_size (sizes[i]) == one_way[i], "incorrect one-way batch");
        check (reqrep_batch_size (sizes[i]) == reqrep[i], "incorrect REQREP batch");
    }
    check (one_way_batch_size (10000) == 419, "one-way batch must round down");
    check (one_way_batch_size (8u << 20) == 1, "one-way batch must be at least one");
    try {
        reqrep_batch_size (8192);
    } catch (const std::invalid_argument &) {
        return;
    }
    throw std::runtime_error ("REQREP size outside the table was accepted");
}

void check_nonzero_hwm_fails ()
{
    char binary[] = "perf_pair";
    char lib[] = "current";
    char transport[] = "inproc";
    char size[] = "64";
    char *args[] = {binary, lib, transport, size};
    std::ostringstream diagnostics;
    auto *previous = std::cerr.rdbuf (diagnostics.rdbuf ());
    bool measured = false;
    const int rc = run_case (
      4, args, "PAIR", ZLINK_SOCKET_PAIR, ZLINK_SOCKET_PAIR,
      [] (void *, void *receiver, const std::string &, const std::string &) {
          check (set_sockopt_u64 (receiver, ZLINK_OPT_RCVHWM, 17, "ZLINK_OPT_RCVHWM"),
                 "set test receiver HWM");
      },
      [&] (void *, void *, batch_t &, const single_socket_options_t &) { measured = true; });
    std::cerr.rdbuf (previous);
    check (rc != 0 && !measured, "nonzero HWM reached the measurement window");
    check (diagnostics.str ().find ("SOCKET_OPTIONS,receiver,0,17,1024") != std::string::npos,
           "receiver HWM readback was not reported");
    check (diagnostics.str ().find ("expected SNDHWM=0 and RCVHWM=0") != std::string::npos,
           "expected a nonzero HWM failure");
}

void check_zero_active_samples_fail (bool reqrep)
{
    char binary[] = "perf_test";
    char lib[] = "current";
    char transport[] = "inproc";
    char size[] = "64";
    char *args[] = {binary, lib, transport, size};
    std::ostringstream diagnostics;
    auto *previous = std::cerr.rdbuf (diagnostics.rdbuf ());
    const int rc = run_case (
      4, args, reqrep ? "DEALER_ROUTER_REQREP" : "PAIR",
      reqrep ? ZLINK_SOCKET_DEALER : ZLINK_SOCKET_PAIR,
      reqrep ? ZLINK_SOCKET_ROUTER : ZLINK_SOCKET_PAIR,
      [] (void *, void *, const std::string &, const std::string &) {},
      [] (void *, void *, batch_t &, const single_socket_options_t &) {
          perf_idle_wait_ms (1000);
      },
      reqrep ? reqrep_batch_size : one_way_batch_size);
    std::cerr.rdbuf (previous);
    check (rc != 0 && diagnostics.str ().find ("no valid active samples") != std::string::npos,
           "expected a zero active sample failure");
}

void check_receive_timeout ()
{
    ctx_guard_t ctx;
    check (ctx.valid (), "create timeout test context");
    socket_guard_t receiver (ctx.get (), ZLINK_SOCKET_PAIR);
    check (receiver.valid (), "create timeout test socket");
    const single_socket_options_t options (false);
    options.apply (receiver.get ());

    const auto read_timeout = [&] () {
        int actual = 0;
        size_t size = sizeof (actual);
        check (zlink_get_option (receiver.get (), ZLINK_OPT_RCVTIMEO, &actual, &size)
                 == ZLINK_CONFIG_OK,
               "read receive timeout");
        return actual;
    };
    constexpr int finish_budget_ms = 500;
    const auto check_blocking_wait = [&] (batch_t &window, bool first) {
        int attempts = 0;
        int timeout = 0;
        const auto result = receive_batch_item (
          window, first, receiver.get (), finish_budget_ms, [&] (zlink_recv_flags_t flags) {
              ++attempts;
              if (!first && attempts == 1) {
                  check (flags == ZLINK_RECV_FLAGS_DONTWAIT, "batch drain must try nonblocking");
                  check (read_timeout () == -1, "unexpected timeout during nonblocking drain");
                  return ZLINK_RECV_NO_DATA;
              }
              check (flags == ZLINK_RECV_FLAGS_NONE, "expected a blocking receive");
              timeout = read_timeout ();
              return ZLINK_RECV_OK;
          });
        check (result == ZLINK_RECV_OK && attempts == (first ? 1 : 2), "unexpected receive attempts");
        check (read_timeout () == -1, "receive timeout was not restored");
        return timeout;
    };
    batch_t batch (64, 2);
    int windows = 0;
    batch.measure (1, [&] (batch_t &window) {
        check (check_blocking_wait (window, true) == -1, "first receive must wait indefinitely");
        check (check_blocking_wait (window, false) == -1, "drain fallback must wait indefinitely");

        // Carry one batch past each window. Only the active window has a batch finish phase.
        perf_idle_wait_ms (SINGLE_WARMUP_MS + 20);
        if (++windows == 1) {
            check (check_blocking_wait (window, true) == -1, "warmup must keep an unlimited wait");
            return;
        }

        const int first_timeout = check_blocking_wait (window, true);
        check (first_timeout > 0 && first_timeout < finish_budget_ms,
               "first receive must use the time left after the active deadline");
        perf_idle_wait_ms (25);
        const int fallback_timeout = check_blocking_wait (window, false);
        check (fallback_timeout > 0 && fallback_timeout < first_timeout,
               "drain fallback must share the first receive's finish budget");

        received_parts_t missing;
        check (receive_batch_item (
                 window, true, receiver.get (), finish_budget_ms, [&] (zlink_recv_flags_t flags) {
                     check (flags == ZLINK_RECV_FLAGS_NONE && read_timeout () > 0,
                            "stalled socket must use a finite blocking wait");
                     return receive_raw (receiver.get (), missing, flags);
                 }) == ZLINK_RECV_NO_DATA,
               "batch finish must time out when the first message never arrives");
        check (read_timeout () == -1, "timed-out receive did not restore the original timeout");

        const auto remaining_ns = window.remaining_receive_wait_ns (finish_budget_ms);
        perf_idle_wait_ms (static_cast<int> (remaining_ns / NS_PER_MS) + 2);
        int attempts = 0;
        const auto expired_receive = [&] (zlink_recv_flags_t flags) {
            ++attempts;
            check (flags == ZLINK_RECV_FLAGS_DONTWAIT, "exhausted budget must never block");
            return ZLINK_RECV_NO_DATA;
        };
        check (receive_batch_item (window, true, receiver.get (), finish_budget_ms, expired_receive)
                   == ZLINK_RECV_NO_DATA && attempts == 0,
               "exhausted budget must stop the first receive");
        check (receive_batch_item (window, false, receiver.get (), finish_budget_ms, expired_receive)
                   == ZLINK_RECV_NO_DATA && attempts == 1,
               "exhausted budget must stop blocking after the drain stalls");
    });
    check (windows == 2, "expected warmup and active windows");

    int submillisecond_attempts = 0;
    const auto submillisecond_receive = [&] (zlink_recv_flags_t flags) {
        ++submillisecond_attempts;
        check (flags == ZLINK_RECV_FLAGS_DONTWAIT && read_timeout () == -1,
               "fractional milliseconds must allow only a nonblocking receive");
        return ZLINK_RECV_OK;
    };
    check (receive_batch_finish (receiver.get (), 1, true, submillisecond_receive)
               == ZLINK_RECV_OK && submillisecond_attempts == 1,
           "first receive must be able to consume queued data with a fractional millisecond left");
    check (receive_batch_finish (receiver.get (), 1, false, submillisecond_receive)
               == ZLINK_RECV_NO_DATA && submillisecond_attempts == 1,
           "stalled drain must not retry with a fractional millisecond left");
}

void check_invalid_records_are_excluded (bool reqrep)
{
    ctx_guard_t ctx;
    check (ctx.valid (), "create test context");
    apply_ctx_options (ctx.get ());
    socket_guard_t sender (ctx.get (), reqrep ? ZLINK_SOCKET_DEALER : ZLINK_SOCKET_PAIR);
    socket_guard_t receiver (ctx.get (), reqrep ? ZLINK_SOCKET_ROUTER : ZLINK_SOCKET_PAIR);
    check (sender.valid () && receiver.valid (), "create test sockets");
    const single_socket_options_t options (false);
    options.apply (sender.get ());
    options.apply (receiver.get ());
    const zlink_routing_id_t sender_id = {4, {'T', 'E', 'S', 'T'}};
    if (reqrep)
        configure_routing_id (sender.get (), sender_id);
    check (setup_connected_pair (receiver.get (), sender.get (), "inproc", "batch-policy"),
           "connect test sockets");

    batch_t batch (64, 8);
    bool verified = false;
    batch.measure (1, [&] (batch_t &window) {
        size_t position = 0;
        const auto submit = [&] (zlink_msg_t *payload) {
            // Invalid records occupy their ordinary batch slot. Send valid
            // records after them to verify that receiving can continue.
            const size_t index = position++;
            zlink_msg_t parts[3];
            const size_t count = index == 0 ? 3 : index == 1 ? 1 : 2;
            if (index == 4 || index == 5) {
                metric::header_t header;
                check (metric::decode_header (zlink_msg_data (payload), 64, &header),
                       "decode test header");
                if (index == 4)
                    header.magic = 0;
                else
                    ++header.seq;
                metric::encode_header (zlink_msg_data (payload), 64, header);
            }
            check (zlink_msg_init_size (&parts[0], index == 3 ? 63 : 64) == 0,
                   "initialize test payload");
            std::memcpy (zlink_msg_data (&parts[0]), zlink_msg_data (payload),
                         zlink_msg_size (&parts[0]));
            for (size_t part = 1; part < count; ++part) {
                check (zlink_msg_init_size (&parts[part], index == 2 ? 1 : 0) == 0,
                       "initialize test tail");
            }
            zlink_completion_id_t completion_id = 0;
            const auto result = reqrep
                                  ? zlink_request (sender.get (), NULL, parts, count,
                                                   ZLINK_SEND_FLAGS_NONE, USE_CORE_REQUEST_TIMEOUT,
                                                   NULL, &completion_id)
                                  : perf_zlink_send_parts (sender.get (), parts, count,
                                                           ZLINK_SEND_FLAGS_NONE);
            zlink_multipart_close (parts, count);
            return result;
        };
        if (reqrep) {
            run_reqrep_batch (sender.get (), receiver.get (), sender_id, window, options.rcvtimeo, submit);
        } else {
            run_one_way_batch (window, receiver.get (), options.rcvtimeo, submit, [&] (received_parts_t &message, zlink_recv_flags_t flags) {
                return receive_raw (receiver.get (), message, flags);
            });
        }
        if (!verified && window.latency.count () > 0) {
            check (window.latency.count () == 3,
                   "expected valid records including the mismatched sequence");
            verified = true;
        }
    });
    check (verified, "valid samples after invalid records were not counted");
}
}

int main ()
{
    try {
        check_defaults ();
        check_receive_timeout ();
        check_nonzero_hwm_fails ();
        check_zero_active_samples_fail (false);
        check_zero_active_samples_fail (true);
        check_invalid_records_are_excluded (false);
        check_invalid_records_are_excluded (true);
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
}
