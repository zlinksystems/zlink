/* SPDX-License-Identifier: MPL-2.0 */

#include "wake_state_dump.hpp"
#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/wake_trace.hpp"
#include "sockets/common/socket_base.hpp"

#include <algorithm>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <thread>

#include <netinet/in.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <unistd.h>
#ifdef __linux__
#include <linux/sockios.h>
#endif

namespace
{
using namespace zlink::wake_trace;
using steady_clock = std::chrono::steady_clock;

bool enabled (const char *name_)
{
    const char *value = std::getenv (name_);
    return value && std::strcmp (value, "1") == 0;
}

uint64_t socket_id (void *handle_)
{
    return value (as_socket_handle (handle_).socket);
}

struct tcp_t
{
    int local = 0;
    int peer = 0;
    int fionread = -1;
    int nwrite = -1;
};

tcp_t read_socket (int fd_, int local_, int peer_)
{
    tcp_t result;
    if (fd_ < 0)
        return result;
    result.local = tcp_port (fd_, false);
    result.peer = tcp_port (fd_, true);
    if (result.local == 0 || result.peer == 0
        || (local_ != 0 && (result.local != local_ || result.peer != peer_)))
        return tcp_t ();
    if (ioctl (fd_, FIONREAD, &result.fionread) != 0)
        result.fionread = -1;
#if defined __APPLE__
    socklen_t len = sizeof (result.nwrite);
    if (getsockopt (fd_, SOL_SOCKET, SO_NWRITE, &result.nwrite, &len) != 0)
        result.nwrite = -1;
#elif defined __linux__
    if (ioctl (fd_, SIOCOUTQ, &result.nwrite) != 0)
        result.nwrite = -1;
#endif
    // The record is an fd number, with no engine pointer dereference or
    // lifetime pin. Discard a kernel sample if the TCP identity changed.
    if (result.local != tcp_port (fd_, false) || result.peer != tcp_port (fd_, true))
        return tcp_t ();
    return result;
}

void token_state (FILE *file_, void *client_, zlink_completion_id_t token_)
{
    socket_handle_t handle = as_socket_handle (client_);
    if (!handle.socket)
        return;
    zlink::socket_completion::queue_state_t &q = handle.socket->completion_runtime ();
    std::lock_guard<std::mutex> lock (q.mutex);
    const char *state = token_ == 0 ? "none" : "absent";
    for (const zlink::socket_completion::reservation_t *r = q.outstanding_head;
         token_ != 0 && r; r = r->outstanding_next) {
        if (r->completion.completion_id == token_) {
            state = r->ready ? "ready" : r->writable_wait_linked ? "waiting" : "reserved";
            break;
        }
    }
    std::fprintf (file_, " queue=%" PRIu64 " token=%" PRIu64 " token_state=%s waiting=%zu ready=%zu",
                  value (&q), uint64_t (token_), state, q.writable_waiting_count.load (),
                  q.ready_writable_count.load ());
}

std::string event_name (const record_t &r_)
{
    return std::string (r_.event, std::strchr (r_.event, ' '));
}

void print_record (FILE *file_, const record_t &r_, const char *prefix_)
{
    if (r_.seq == 0)
        return;
    const char *field = std::strchr (r_.event, ' ');
    std::fprintf (file_, "%s seq=%" PRIu64 " ns=%" PRIu64 " thread=%" PRIx64 " ev=%.*s",
                  prefix_, r_.seq, r_.ns, r_.thread,
                  static_cast<int> (field - r_.event), r_.event);
    for (size_t i = 0; field; ++i) {
        const char *const start = field + 1;
        field = std::strchr (start, ' ');
        const int len = static_cast<int> (field ? field - start : std::strlen (start));
        if (r_.values[i] > INT64_MAX)
            std::fprintf (file_, " %.*s=%" PRId64, len, start,
                          static_cast<int64_t> (r_.values[i]));
        else
            std::fprintf (file_, " %.*s=%" PRIu64, len, start, r_.values[i]);
    }
    std::fputc ('\n', file_);
}

void print_ring (FILE *file_, const std::vector<record_t> &records_, int offset_)
{
    std::fprintf (file_, "WAKE_RING_BEGIN offset_ms=%d records=%zu\n",
                  offset_, records_.size ());
    for (const record_t &entry : records_)
        print_record (file_, entry, "WAKE_RING");
    std::fputs ("WAKE_RING_END\n", file_);
}

typedef std::map<uint64_t, record_t> by_object_t;
struct dump_state_t
{
    uint64_t cursor = 0;
    uint64_t missing = 0;
    std::map<std::string, by_object_t> latest;
    std::map<uint64_t, tcp_t> ports;

    std::vector<record_t> harvest ()
    {
        ring_t &r = ring ();
        const uint64_t end = r.next.load (std::memory_order_acquire);
        const uint64_t begin = std::max (cursor, end > ring_size ? end - ring_size : 0);
        missing += begin - cursor;
        std::vector<record_t> records;
        records.reserve (end - begin);
        for (uint64_t i = begin; i != end; ++i) {
            slot_t &slot = r.slots[i % ring_size];
            if (!slot.busy.test_and_set (std::memory_order_acquire)) {
                const record_t entry = slot.record;
                slot.busy.clear (std::memory_order_release);
                if (entry.seq == i + 1) {
                    records.push_back (entry);
                    continue;
                }
            }
            ++missing;
        }
        cursor = end;
        return records;
    }

    void update (const std::vector<record_t> &records_)
    {
        for (const record_t &entry : records_) {
            const std::string name = event_name (entry);
            if (name == "engine_link" || name == "engine_close" || name == "session_link"
                || name == "engine_state" || name == "read_submit" || name == "read_complete"
                || name == "write_pending" || name == "decoder_stage" || name == "decoder_reservation"
                || name == "decoder_physical_result" || name == "physical_admission"
                || name == "decoder_credit_reject" || name == "reader_ledger" || name == "writer_ledger" || name == "pipe_hwm" || name == "credit_apply_return"
                || name == "writable_target")
                latest[name][entry.values[0]] = entry;
        }
    }

    void last (FILE *file_, const char *event_, uint64_t key_)
    {
        const by_object_t &entries = latest[event_];
        const by_object_t::const_iterator entry = entries.find (key_);
        if (entry != entries.end ())
            print_record (file_, entry->second, "LAST");
    }

    void pipe (FILE *file_, uint64_t writer_, uint64_t reader_)
    {
        if (writer_ == 0 || reader_ == 0)
            return;
        last (file_, "writer_ledger", writer_);
        last (file_, "reader_ledger", reader_);
        last (file_, "pipe_hwm", writer_);
        last (file_, "pipe_hwm", reader_);
        last (file_, "credit_apply_return", writer_);
        last (file_, "decoder_credit_reject", writer_);
        last (file_, "decoder_physical_result", writer_);
        const auto physical = latest["decoder_physical_result"].find (writer_);
        if (physical != latest["decoder_physical_result"].end ())
            last (file_, "physical_admission", physical->second.values[1]);
        const record_t &out = latest["writer_ledger"][writer_];
        const record_t &in = latest["reader_ledger"][reader_];
        if (!out.seq || !in.seq || out.values[1] != in.values[1])
            return;
        const uint64_t consumed = in.values[2] + in.values[3];
        const uint64_t queued = out.values[4] > consumed ? out.values[4] - consumed : 0;
        const uint64_t in_flight = out.values[2] > out.values[5]
                                     ? out.values[2] - out.values[5] : 0;
        std::fprintf (file_, "DIRECTION writer=%" PRIu64 " reader=%" PRIu64
                      " queued=%" PRIu64 " incomplete=%" PRIu64 " in_flight_cached=%" PRIu64
                      " published_credit=%" PRIu64 " cached_credit=%" PRIu64
                      " write_sample_ns=%" PRIu64 " read_sample_ns=%" PRIu64 "\n",
                      writer_, reader_, queued, std::min (queued, out.values[3]), in_flight,
                      in.values[2], out.values[5], out.ns, in.ns);
    }

    void connection (FILE *file_, const record_t &engine_, const char *role_)
    {
        const uint64_t engine = engine_.values[0];
        const uint64_t session = engine_.values[1];
        const tcp_t &tcp = ports[engine];
        std::fprintf (file_, "CONNECTION role=%s engine=%" PRIu64 " session=%" PRIu64
                      " fd=%" PRIu64 " local_port=%d peer_port=%d fionread=%d nwrite=%d\n",
                      role_, engine, session, engine_.values[5],
                      tcp.local, tcp.peer, tcp.fionread, tcp.nwrite);
        print_record (file_, engine_, "LAST");
        last (file_, "engine_state", engine);
        last (file_, "read_submit", engine);
        last (file_, "read_complete", engine);
        last (file_, "write_pending", engine);
        last (file_, "decoder_stage", session);
        last (file_, "decoder_reservation", session);
        const record_t &link = latest["session_link"][session];
        print_record (file_, link, "LAST");
        pipe (file_, link.values[3], link.values[4]);
        pipe (file_, link.values[4], link.values[3]);
    }

    void sample (FILE *file_, const char *stage_, int offset_, void *server_,
                 const std::vector<void *> &clients_, const std::vector<size_t> &accepted_,
                 const std::vector<size_t> &drained_,
                 const std::vector<zlink_completion_id_t> &tokens_,
                 std::vector<record_t> &records_)
    {
        const uint64_t started = now_ns ();
        records_ = harvest ();
        update (records_);
        std::map<uint64_t, const record_t *> client_sockets;
        std::map<std::pair<uint64_t, uint64_t>, const record_t *> server_ports;
        const uint64_t server_id = socket_id (server_);
        for (const auto &entry : latest["engine_link"]) {
            const record_t &engine = entry.second;
            const auto closed = latest["engine_close"].find (entry.first);
            if (closed != latest["engine_close"].end () && closed->second.seq > engine.seq)
                continue;
            tcp_t &tcp = ports[entry.first];
            tcp = read_socket (static_cast<int> (engine.values[5]),
                               static_cast<int> (engine.values[7]),
                               static_cast<int> (engine.values[8]));
            if (engine.values[2] == server_id && engine.values[8] != 0)
                server_ports[{engine.values[8], engine.values[7]}] = &engine;
            if (engine.values[6])
                client_sockets[engine.values[2]] = &engine;
        }

        std::fprintf (file_, "WAKE_DUMP stage=%s offset_ms=%d sample_ns=%" PRIu64
                      " next_seq=%" PRIu64 " missing=%" PRIu64 " writer_drops=%" PRIu64 "\n",
                      stage_, offset_, started, cursor + 1, missing, ring ().lost.load ());
        for (size_t i = 0; i != clients_.size (); ++i) {
            const uint64_t id = socket_id (clients_[i]);
            std::fprintf (file_, "CLIENT index=%zu socket=%" PRIu64 " handle=%" PRIu64
                          " accepted=%zu received_at_verdict=%zu",
                          i, id, value (clients_[i]), accepted_[i], drained_[i]);
            token_state (file_, clients_[i], tokens_[i]);
            std::fputc ('\n', file_);
            last (file_, "writable_target", id);
            const auto client = client_sockets.find (id);
            if (client == client_sockets.end ())
                continue;
            const record_t &engine = *client->second;
            connection (file_, engine, "client");
            const auto server = server_ports.find ({engine.values[7], engine.values[8]});
            if (server != server_ports.end ())
                connection (file_, *server->second, "server");
        }
        std::fputs ("WAKE_DUMP_END\n", file_);
        std::fflush (file_);
    }
};

void print_receive (FILE *file_, const char *label_,
                    const wake_probe::receive_t &recv_,
                    const std::vector<size_t> &accepted_,
                    const std::vector<size_t> &drained_)
{
    std::fprintf (file_, "%s enter_ns=%" PRIu64 " return_ns=%" PRIu64
                  " client=%u sequence=%u rc=%d errno=%d",
                  label_, recv_.enter_ns, recv_.return_ns, recv_.client,
                  recv_.sequence, recv_.rc, recv_.error);
    if (recv_.client < accepted_.size ())
        std::fprintf (file_, " client_accepted=%zu client_received=%zu",
                      accepted_[recv_.client], drained_[recv_.client]);
    std::fputc ('\n', file_);
}

struct observation_t
{
    std::vector<std::vector<bool> > seen;
    std::vector<wake_probe::receive_t> calls;
    uint64_t started = 0;
    uint64_t ended = 0;

    void run (void *server_, const std::vector<size_t> &accepted_,
              const std::vector<size_t> &drained_, bool retried_,
              std::vector<unsigned char> &payload_, int timeout_)
    {
        for (size_t i = 0; i != accepted_.size (); ++i) {
            seen.push_back (std::vector<bool> (accepted_[i] + (retried_ ? 1 : 0)));
            const size_t prior = std::min (seen.back ().size (), drained_[i]);
            std::fill_n (seen.back ().begin (), prior, true);
        }
        started = now_ns ();
        const auto until = steady_clock::now () + std::chrono::seconds (15);
        while (steady_clock::now () < until) {
            wake_probe::receive_t recv;
            recv.enter_ns = now_ns ();
            const auto left = std::chrono::duration_cast<std::chrono::milliseconds> (
              until - steady_clock::now ()).count ();
            int flags = 0;
            if (left < timeout_) {
                if (left <= 0)
                    break;
                // Keep the original RCVTIMEO on the socket. Use the remaining
                // observation window for the last wait.
                zlink_pollitem_t item = {server_, 0, ZLINK_POLLIN, 0};
                zlink_config_result_t error = ZLINK_CONFIG_OK;
                if (zlink_poll (&item, 1, static_cast<long> (left), &error) <= 0)
                    break;
                flags = ZLINK_RECV_FLAGS_DONTWAIT;
            }
            recv.rc = zlink_recv (server_, payload_.data (), payload_.size (), flags);
            recv.error = recv.rc == -1 ? zlink_errno () : 0;
            recv.return_ns = now_ns ();
            if (recv.rc == static_cast<int> (payload_.size ())) {
                std::memcpy (&recv.client, payload_.data (), sizeof (recv.client));
                std::memcpy (&recv.sequence, payload_.data () + sizeof (recv.client),
                             sizeof (recv.sequence));
                if (recv.client < seen.size () && recv.sequence < seen[recv.client].size ())
                    seen[recv.client][recv.sequence] = true;
            }
            calls.push_back (recv);
            if (recv.rc == -1 && recv.error != EAGAIN && recv.error != EINTR)
                break;
        }
        ended = now_ns ();
    }

    void print (FILE *file_, uint64_t verdict_, const std::vector<size_t> &accepted_,
                const std::vector<size_t> &drained_) const
    {
        uint64_t first = 0;
        uint64_t longest = 0;
        for (const wake_probe::receive_t &recv : calls) {
            if (first == 0 && recv.client != UINT32_MAX)
                first = recv.return_ns;
            longest = std::max (longest, recv.return_ns - recv.enter_ns);
            print_receive (file_, "OBS_RECV", recv, accepted_, drained_);
        }
        std::fprintf (file_, "OBS_SUMMARY started_ns=%" PRIu64 " ended_ns=%" PRIu64
                      " first_extra_ns=%" PRIu64 " blocked_ns=%" PRIu64
                      " blocked_censored=%d longest_call_ns=%" PRIu64 " calls=%zu\n",
                      started, ended, first, (first ? first : ended) - verdict_,
                      first == 0, longest, calls.size ());
        for (size_t i = 0; i != seen.size (); ++i) {
            std::fprintf (file_, "OBS_MISSING client=%zu sequence=", i);
            for (size_t seq = 0; seq != seen[i].size (); ++seq)
                if (!seen[i][seq])
                    std::fprintf (file_, "%zu,", seq);
            std::fputc ('\n', file_);
        }
    }
};
}

wake_probe::scope_t::scope_t () :
    enabled (::enabled ("ZLINK_WAKE_DUMP")),
    observe (enabled && ::enabled ("ZLINK_WAKE_OBSERVE")),
    force (observe && ::enabled ("ZLINK_WAKE_FORCE_DUMP"))
{
    if (enabled)
        ring ().active.store (true, std::memory_order_relaxed);
}

wake_probe::scope_t::~scope_t ()
{
    if (enabled)
        ring ().active.store (false, std::memory_order_relaxed);
}

void wake_probe::dump (const char *stage_, void *server_,
                       const std::vector<void *> &clients_,
                       const std::vector<size_t> &accepted_,
                       const std::vector<size_t> &drained_,
                       const std::vector<zlink_completion_id_t> &tokens_,
                       bool retried_, const receive_t &last_,
                       const receive_t &failure_, bool observe_,
                       std::vector<unsigned char> &payload_, int recv_timeout_ms_)
{
    const int saved_errno = errno;
    const char *dir = std::getenv ("ZLINK_WAKE_DUMP_DIR");
    const std::string path = std::string (dir && *dir ? dir : ".") + "/wake-dump-"
                             + std::to_string (getpid ()) + ".txt";
    FILE *file = std::fopen (path.c_str (), "a");
    if (!file) {
        std::fprintf (stderr, "wake dump open failed path=%s errno=%d\n", path.c_str (), errno);
        errno = saved_errno;
        return;
    }
    const auto verdict = std::chrono::time_point<steady_clock> (
      std::chrono::duration_cast<steady_clock::duration> (
        std::chrono::nanoseconds (failure_.return_ns)));
    print_receive (file, "LAST_RECV", last_, accepted_, drained_);
    print_receive (file, "VERDICT_RECV", failure_, accepted_, drained_);
    dump_state_t state;
    const int offsets[] = {0, 500, 1000, 2000, 5000, 15000};
    std::vector<record_t> batches[sizeof (offsets) / sizeof (offsets[0])];
    state.sample (file, stage_, offsets[0], server_, clients_, accepted_, drained_,
                  tokens_, batches[0]);
    std::thread sampler ([&] {
        for (size_t i = 1; i != 5; ++i) {
            std::this_thread::sleep_until (
              verdict + std::chrono::milliseconds (offsets[i]));
            state.sample (file, stage_, offsets[i], server_, clients_, accepted_,
                          drained_, tokens_, batches[i]);
        }
    });
    observation_t observation;
    const bool continue_receiving = observe_ && failure_.error == EAGAIN;
    if (continue_receiving)
        observation.run (server_, accepted_, drained_, retried_, payload_, recv_timeout_ms_);
    sampler.join ();
    if (continue_receiving) {
        state.sample (file, stage_, offsets[5], server_, clients_, accepted_, drained_,
                      tokens_, batches[5]);
        observation.print (file, failure_.return_ns, accepted_, drained_);
    }
    // Format the bulk trace after the timed snapshots. In particular a slow
    // artifact filesystem must not delay the 500 ms kernel/owner comparison.
    const size_t batch_count = continue_receiving ? 6 : 5;
    for (size_t i = 0; i != batch_count; ++i)
        print_ring (file, batches[i], offsets[i]);
    std::fclose (file);
    errno = saved_errno;
}
