/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_TEST_CONTRACT_ZMP_ENGINE_FIXTURE_HPP
#define ZLINK_TEST_CONTRACT_ZMP_ENGINE_FIXTURE_HPP

#include "contract_socket_pair_fixture.hpp"
#include "testutil_zmp_wire.hpp"
#include "core/ctx.hpp"
#include "core/io_thread.hpp"
#include "utils/ip.hpp"
#include "core/session_base.hpp"
#include "runtime/engine/asio/asio_zmp_engine.hpp"
#include "runtime/engine/asio/i_asio_transport.hpp"
#include <boost/asio/post.hpp>
#include <cstdlib>
#include <deque>
#include <memory>
#include <stdexcept>

namespace zlink
{
class ctx_termination_test_access_t
{
  public:
    struct fixture_io_deleter_t
    {
        void operator() (io_thread_t *io_) const
        {
            ctx_t *ctx = io_->get_ctx ();
            {
                scoped_lock_t lock (ctx->_slot_sync);
                ctx->_socket_registry.release_unused_socket_slot (io_->get_tid ());
            }
            delete io_;
        }
    };

    using fixture_io_t = std::unique_ptr<io_thread_t, fixture_io_deleter_t>;

    static fixture_io_t make_fixture_io (ctx_t *ctx_)
    {
        scoped_lock_t lock (ctx_->_slot_sync);
        ctx_socket_registry_t &registry = ctx_->_socket_registry;
        if (!registry.has_available_socket_slot ())
            throw std::runtime_error ("No context slot available for the ZMP fixture I/O thread");
        const uint32_t tid = registry.claim_socket_slot ();
        try {
            std::unique_ptr<io_thread_t> io (new io_thread_t (ctx_, tid));
            if (!io->get_mailbox ()->valid ())
                throw std::runtime_error ("Could not create the ZMP fixture I/O mailbox");
            registry.bind_mailbox (tid, io->get_mailbox ());
            return fixture_io_t (io.release ());
        } catch (...) {
            registry.release_unused_socket_slot (tid);
            throw;
        }
    }
};

class session_termination_test_access_t
{
  public:
    static options_t options_for (own_t *owner_) { return owner_->options; }
    static options_t attempt_options (socket_base_t *socket_, const char *endpoint_)
    {
        options_t result = socket_->options;
        for (size_t i = 0; i < socket_->endpoint_runtime ().attached_pipe_count (); ++i) {
            const auto attempt = socket_->endpoint_runtime ().inprocs.attempt_for_pipe (
              socket_->endpoint_runtime ().attached_pipe (i));
            if (attempt && attempt->endpoint == endpoint_) {
                result.connection_attempt = attempt;
                break;
            }
        }
        return result;
    }
    static size_t retained_connect_count (socket_base_t *socket_)
    {
        size_t count = 0;
        for (const auto &entry : socket_->endpoint_runtime ().endpoints)
            if (entry.second.local_type == endpoint_type_connect && !entry.second.pipe
                && !entry.second.endpoint && entry.second.connection_attempt)
                ++count;
        return count;
    }
    static own_t *owner_of (own_t *child_) { return child_->_owner; }
    //  Make a socket the owner of a fixture session the way production does
    //  (own_t::launch_child = set_owner + send_own, minus the plug the fixture
    //  never needs): the owner is set synchronously before any command exists
    //  for the session, and ownership is published through the socket mailbox.
    static void adopt_child (own_t *owner_, own_t *child_)
    {
        child_->set_owner (owner_);
        owner_->send_own (owner_, child_);
    }
    static void finish_plug (own_t *object_) { object_->process_seqnum (); }
    static void terminate (own_t *object_) { object_->terminate (); }
    static bool attached_pipe_connection_ids_are_live (socket_base_t *socket_, size_t expected_)
    {
        std::vector<pipe_t *> pipes;
        socket_->snapshot_attached_pipes (&pipes);
        if (pipes.size () != expected_)
            return false;
        for (size_t i = 0; i != pipes.size (); ++i) {
            const uint64_t live = pipes[i]->get_transport_connection_id ();
            if (live == 0 || pipes[i]->get_endpoint_pair ().connection_id != live)
                return false;
        }
        return true;
    }
    static socket_monitor_runtime_t &monitor_for (socket_base_t *socket_)
    {
        if (!socket_) {
            TEST_FAIL_MESSAGE ("Expected Non-NULL");
            std::abort ();
        }
        return socket_->monitor_runtime ();
    }
};
}

// Exercise the monitor producer and its real queue without starting the public
// monitor's independent command executor or dispatch worker.
struct contract_zmp_monitor_t
{
    contract_zmp_monitor_t (void *socket_, uint64_t events_) :
        runtime (
          zlink::session_termination_test_access_t::monitor_for (as_socket_handle (socket_).socket))
    {
        runtime.reset_worker_state (UINT64_MAX, sizeof (zlink::socket_monitor_event_record_t));
        runtime.events = events_;
        runtime.events_atomic.store (events_, std::memory_order_release);
    }
    ~contract_zmp_monitor_t ()
    {
        runtime.events_atomic.store (0, std::memory_order_release);
        runtime.events = 0;
        runtime.stop_task ();
    }
    bool next (zlink::socket_monitor_event_record_t *record_)
    {
        if (!runtime.copy_worker_event (record_))
            return false;
        runtime.complete_worker_event ();
        return true;
    }
    zlink::socket_monitor_runtime_t &runtime;
};

// The real engine owns this transport. Tests supply input and acknowledge
// output explicitly; transport I/O uses no descriptor, clock, or network.
// The engine constructor still requires an unconnected descriptor for its
// peer-address and nonblocking setup; that descriptor never carries data.
struct contract_zmp_transport_state_t
{
    contract_zmp_transport_state_t (bool messages_, bool encrypted_) :
        io (NULL),
        opened (false),
        messages (messages_),
        encrypted (encrypted_),
        hold_writes (false),
        defer_read_abort (false),
        destroyed (0),
        sync_write_attempts (0),
        read_buffer (NULL),
        read_capacity (0)
    {
    }
    boost::asio::io_context *io;
    bool opened, messages, encrypted, hold_writes, defer_read_abort;
    //  The engine deletes its transport from its destructor, so this counts
    //  engine deletions.
    size_t destroyed;
    size_t sync_write_attempts;
    unsigned char *read_buffer;
    size_t read_capacity;
    zlink::i_asio_transport::completion_callback_t read_handler;
    std::deque<std::vector<unsigned char>> incoming, outgoing;
    std::deque<size_t> outgoing_buffer_counts;
    //  The buffers of the last async_writev(), as a real transport would keep
    //  referencing them until it completes.
    std::vector<boost::asio::const_buffer> writev_buffers;
    std::deque<std::pair<zlink::i_asio_transport::completion_callback_t, size_t>> writes;

    void deliver ()
    {
        if (!opened || !read_handler || incoming.empty ())
            return;
        std::vector<unsigned char> &front = incoming.front ();
        const size_t size = std::min (front.size (), read_capacity);
        TEST_ASSERT_TRUE (!messages || size == front.size ());
        memcpy (read_buffer, &front[0], size);
        front.erase (front.begin (), front.begin () + size);
        if (front.empty ())
            incoming.pop_front ();
        const zlink::i_asio_transport::completion_callback_t handler = read_handler;
        read_handler = zlink::i_asio_transport::completion_callback_t ();
        boost::asio::post (*io, [handler, size] { handler (boost::system::error_code (), size); });
    }
    void feed (const std::vector<unsigned char> &bytes_)
    {
        TEST_ASSERT_TRUE (opened);
        incoming.push_back (bytes_);
        deliver ();
    }
    void drain_writes ()
    {
        while (!writes.empty ()) {
            const std::pair<zlink::i_asio_transport::completion_callback_t, size_t> next =
              writes.front ();
            writes.pop_front ();
            boost::asio::post (*io,
                               [next] { next.first (boost::system::error_code (), next.second); });
        }
    }
};

struct contract_zmp_wire_frame_t
{
    unsigned char flags, kind;
    uint64_t sequence;
    std::vector<unsigned char> body;
};

inline std::vector<contract_zmp_wire_frame_t>
contract_zmp_take_output (contract_zmp_transport_state_t &state_)
{
    std::vector<unsigned char> bytes;
    while (!state_.outgoing.empty ()) {
        test_zmp_wire::append_wire_frame (&bytes, state_.outgoing.front ());
        state_.outgoing.pop_front ();
    }
    std::vector<contract_zmp_wire_frame_t> frames;
    for (size_t offset = 0; offset < bytes.size ();) {
        TEST_ASSERT_TRUE (bytes.size () - offset >= test_zmp_wire::zmp_header_size);
        const unsigned char *data = &bytes[offset];
        TEST_ASSERT_EQUAL_UINT8 (test_zmp_wire::zmp_magic, data[0]);
        TEST_ASSERT_EQUAL_UINT8 (test_zmp_wire::zmp_version, data[1]);
        const bool extended = test_zmp_wire::zmp_is_request_reply_kind (data[3]);
        const size_t header =
          extended ? test_zmp_wire::zmp_request_reply_header_size : test_zmp_wire::zmp_header_size;
        const size_t size = test_zmp_wire::get_uint32 (&data[4]);
        TEST_ASSERT_TRUE (header + size <= bytes.size () - offset);
        contract_zmp_wire_frame_t frame;
        frame.flags = data[2];
        frame.kind = data[3];
        frame.sequence = extended ? test_zmp_wire::get_uint64 (&data[8]) : 0;
        frame.body.assign (data + header, data + header + size);
        frames.push_back (frame);
        offset += header + size;
    }
    return frames;
}

class contract_zmp_transport_t : public zlink::i_asio_transport
{
  public:
    explicit contract_zmp_transport_t (
      const std::shared_ptr<contract_zmp_transport_state_t> &state_) :
        state (state_)
    {
    }
    ~contract_zmp_transport_t () ZLINK_OVERRIDE { ++state->destroyed; }
    bool open (boost::asio::io_context &io_, zlink::fd_t) ZLINK_OVERRIDE
    {
        state->io = &io_;
        state->opened = true;
        return true;
    }
    bool is_open () const ZLINK_OVERRIDE { return state->opened; }
    void close () ZLINK_OVERRIDE
    {
        state->opened = false;
        const completion_callback_t pending_read = state->read_handler;
        state->read_handler = completion_callback_t ();
        if (pending_read && !state->defer_read_abort && state->io) {
            boost::asio::post (*state->io, [pending_read] {
                pending_read (boost::asio::error::operation_aborted, 0);
            });
        }
        while (!state->writes.empty ()) {
            const completion_callback_t pending_write = state->writes.front ().first;
            state->writes.pop_front ();
            if (pending_write && state->io) {
                boost::asio::post (*state->io, [pending_write] {
                    pending_write (boost::asio::error::operation_aborted, 0);
                });
            }
        }
    }
    void async_read_some (unsigned char *buffer_,
                          size_t size_,
                          completion_callback_t handler_) ZLINK_OVERRIDE
    {
        TEST_ASSERT_FALSE (bool (state->read_handler));
        state->read_buffer = buffer_;
        state->read_capacity = size_;
        state->read_handler = handler_;
        state->deliver ();
    }
    size_t read_some (unsigned char *, size_t) ZLINK_OVERRIDE
    {
        errno = EAGAIN;
        return 0;
    }
    bool supports_speculative_write () const ZLINK_OVERRIDE { return false; }
    bool supports_gather_write () const ZLINK_OVERRIDE { return state->messages; }
    bool has_message_boundaries () const ZLINK_OVERRIDE { return state->messages; }
    bool is_encrypted () const ZLINK_OVERRIDE { return state->encrypted; }
    const char *name () const ZLINK_OVERRIDE { return "unit-memory"; }
    void async_write_some (const unsigned char *buffer_,
                           size_t size_,
                           completion_callback_t handler_) ZLINK_OVERRIDE
    {
        state->outgoing.push_back (std::vector<unsigned char> (buffer_, buffer_ + size_));
        state->outgoing_buffer_counts.push_back (1);
        state->writes.push_back (std::make_pair (handler_, size_));
        if (!state->hold_writes)
            state->drain_writes ();
    }
    void async_writev (const boost::asio::const_buffer *buffers_,
                       size_t buffer_count_,
                       completion_callback_t handler_) ZLINK_OVERRIDE
    {
        std::vector<unsigned char> bytes;
        for (size_t i = 0; i != buffer_count_; ++i) {
            const unsigned char *const data =
              static_cast<const unsigned char *> (buffers_[i].data ());
            bytes.insert (bytes.end (), data, data + buffers_[i].size ());
        }
        state->outgoing.push_back (bytes);
        state->outgoing_buffer_counts.push_back (buffer_count_);
        state->writev_buffers.assign (buffers_, buffers_ + buffer_count_);
        state->writes.push_back (std::make_pair (handler_, bytes.size ()));
        if (!state->hold_writes)
            state->drain_writes ();
    }
    size_t write_some (const unsigned char *, size_t) ZLINK_OVERRIDE
    {
        ++state->sync_write_attempts;
        errno = EAGAIN;
        return 0;
    }

  private:
    std::shared_ptr<contract_zmp_transport_state_t> state;
};

class contract_zmp_session_t : public zlink::session_base_t
{
  public:
    contract_zmp_session_t (zlink::io_thread_t *io_,
                            zlink::socket_base_t *socket_,
                            const zlink::options_t &options_,
                            bool *alive_) :
        session_base_t (io_, false, socket_, options_, NULL),
        test_output_enabled (false),
        alive (alive_)
    {
        *alive = true;
    }
    ~contract_zmp_session_t () ZLINK_OVERRIDE
    {
        while (!test_output.empty ()) {
            const int rc = test_output.front ().close ();
            errno_assert (rc == 0);
            test_output.pop_front ();
        }
        *alive = false;
    }
    void stop () { terminate (); }
    int pull_msg (zlink::msg_t *msg_) ZLINK_OVERRIDE
    {
        if (!test_output_enabled)
            return session_base_t::pull_msg (msg_);
        if (test_output.empty ()) {
            errno = EAGAIN;
            return -1;
        }
        const int rc = msg_->move (test_output.front ());
        errno_assert (rc == 0);
        test_output.pop_front ();
        return 0;
    }
    void queue_test_output (zlink::msg_t &msg_)
    {
        test_output.emplace_back ();
        const int init_rc = test_output.back ().init ();
        errno_assert (init_rc == 0);
        const int move_rc = test_output.back ().move (msg_);
        errno_assert (move_rc == 0);
    }

    bool test_output_enabled;

  private:
    bool *alive;
    std::deque<zlink::msg_t> test_output;
};

// The caller keeps the socket and context alive until the fixture has drained
// the session and returned its mailbox slot.
struct contract_zmp_engine_t
{
    contract_zmp_engine_t (void *socket_,
                           bool messages_ = false,
                           bool encrypted_ = false,
                           size_t out_batch_size_ = 0,
                           bool hold_initial_writes_ = false,
                           int handshake_ivl_ = 0) :
        core (as_socket_handle (socket_).socket),
        io (zlink::ctx_termination_test_access_t::make_fixture_io (core->get_ctx ())),
        state (new contract_zmp_transport_state_t (messages_, encrypted_)),
        alive (false),
        engine (NULL),
        descriptor (zlink::open_socket (AF_INET, SOCK_STREAM, IPPROTO_TCP))
    {
        TEST_ASSERT_NOT_EQUAL (zlink::retired_fd, descriptor);
        state->hold_writes = hold_initial_writes_;
        zlink::options_t options = zlink::session_termination_test_access_t::options_for (core);
        if (out_batch_size_ != 0)
            options.out_batch_size = static_cast<int> (out_batch_size_);
        options.handshake_ivl = handshake_ivl_;
        options.linger.store (0);
        options.transport_pair_initiator = false;
        session = new contract_zmp_session_t (io.get (), core, options, &alive);
        //  The socket owns its sessions in production; do the same so that a
        //  termination request is routed through the owner (own_t::terminate ->
        //  term_req -> process_term_req), which drops a repeated request.
        zlink::session_termination_test_access_t::adopt_child (core, session);
        std::unique_ptr<zlink::i_asio_transport> transport (new contract_zmp_transport_t (state));
        engine = new zlink::asio_zmp_engine_t (
          descriptor, options, zlink::make_unconnected_bind_endpoint_pair ("unit://memory"),
          std::move (transport));
        zlink::command_t command = {};
        command.destination = session;
        command.type = zlink::command_t::attach;
        command.args.attach.engine = engine;
        session->inc_seqnum ();
        session->process_command (command);
        pump ();
    }
    ~contract_zmp_engine_t ()
    {
        if (alive)
            session->stop ();
        //  The owner routes termination to the fixture I/O mailbox.
        wait_applied ([&] { return !alive; });
        TEST_ASSERT_FALSE (alive);
        close (descriptor);
    }
    void pump ()
    {
        size_t work;
        do {
            work = contract_socket_pair_t::pump_owner (core);
            //  This I/O thread is never started. Poll its mailbox and
            //  transport callbacks here, outside the socket command turn.
            io->get_io_context ().restart ();
            work += io->get_io_context ().poll ();
        } while (work != 0);
    }
    //  Pump both mailboxes until the caller observes the expected state.
    //  Same progress budget as unittest_monitor_queue_accounting.cpp:44.
    static constexpr int applied_timeout_ms = 3000;
    template <typename Predicate> bool wait_applied (Predicate applied_)
    {
        return zlink_test_wait_until (applied_timeout_ms, [&] {
            pump ();
            return applied_ ();
        });
    }
    void feed (const std::vector<unsigned char> &bytes_)
    {
        state->feed (bytes_);
        pump ();
    }
    bool transfer_to (contract_zmp_engine_t &peer_)
    {
        pump ();
        const bool available = !state->outgoing.empty ();
        while (!state->outgoing.empty ()) {
            const std::vector<unsigned char> bytes = state->outgoing.front ();
            state->outgoing.pop_front ();
            peer_.feed (bytes);
        }
        return available;
    }
    void handshake (unsigned char peer_type_,
                    const char *rid_,
                    unsigned char lanes_ = 1,
                    unsigned char lane_ = 0)
    {
        std::vector<unsigned char> hello;
        hello.push_back (test_zmp_wire::zmp_control_hello);
        hello.push_back (peer_type_);
        hello.push_back (static_cast<unsigned char> (strlen (rid_)));
        hello.insert (hello.end (), rid_, rid_ + strlen (rid_));
        feed (test_zmp_wire::control_frame (hello));
        std::vector<unsigned char> ready (1, test_zmp_wire::zmp_control_ready);
        const char *type = peer_type_ == test_zmp_wire::socket_dealer   ? "DEALER"
                           : peer_type_ == test_zmp_wire::socket_router ? "ROUTER"
                                                                        : "PAIR";
        test_zmp_wire::zmp_metadata::append_property (ready, "Socket-Type", type, strlen (type));
        test_zmp_wire::zmp_metadata::append_property (ready, "Routing-Id", rid_, strlen (rid_));
        const unsigned char maximum[8] = {};
        test_zmp_wire::zmp_metadata::append_property (ready, "Zlink-Max-Message-Size", maximum, 8);
        if (peer_type_ == test_zmp_wire::socket_dealer
            || peer_type_ == test_zmp_wire::socket_router) {
            test_zmp_wire::zmp_metadata::append_property (ready, "Zlink-Lane", &lane_, 1);
            test_zmp_wire::zmp_metadata::append_property (ready, "Zlink-Lane-Count", &lanes_, 1);
        }
        feed (test_zmp_wire::control_frame (ready));
    }
    zlink::socket_base_t *core;
    zlink::ctx_termination_test_access_t::fixture_io_t io;
    std::shared_ptr<contract_zmp_transport_state_t> state;
    bool alive;
    zlink::asio_zmp_engine_t *engine;
    zlink::fd_t descriptor;
    contract_zmp_session_t *session;
};
#endif
