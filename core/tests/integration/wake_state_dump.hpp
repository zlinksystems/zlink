/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_TEST_WAKE_STATE_DUMP_HPP
#define ZLINK_TEST_WAKE_STATE_DUMP_HPP

//  Failure-moment state dump for the 100-client DEALER wake test. The test
//  calls it only after it has already decided that the case failed. It reads
//  existing Core state (pipes, sessions, engines, sockets) and never writes to
//  it. Built only into test executables that link test-core
//  (ZLINK_BUILD_TESTS).

#include <stddef.h>
#include <stdint.h>
#include <vector>

struct wake_dump_input_t
{
    //  Moment of the dump: "drain_eagain", "pollout_timeout", or "pollout_sample".
    const char *stage;
    void *server;
    //  Public handles, index == client index used by the test.
    std::vector<void *> clients;
    //  Records the server received per client during the drain.
    std::vector<size_t> drained;
    //  Milliseconds after drain start at which the client's poller reported
    //  POLLOUT, or -1 when it had not (yet).
    std::vector<int64_t> pollout_ms;
    //  WRITABLE completion token captured when the client's send got EAGAIN.
    std::vector<uint64_t> wait_tokens;
    uint64_t trace_start_ns;  // Exclude identities reused from earlier cases.
    int64_t elapsed_since_drain_start_ms;
    size_t drained_total;
    int drain_errno;
};

//  Prints one summary line plus one line per abnormal client to stdout and
//  appends the same text to <ZLINK_WAKE_DUMP_DIR or .>/wake-dump-<pid>.txt.
//  Each stage dumps at most once per process.
void wake_state_dump (const wake_dump_input_t &input_);

//  Test-process stall watcher: start once at test start, stop (join) at the
//  end. Fires once when an I/O slot stays in phase 6 or 7 for over 500 ms.
void wake_stall_watch_start ();
void wake_stall_watch_stop ();

#endif
