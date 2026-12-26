/* SPDX-License-Identifier: MPL-2.0 */

//  ROUTER-ROUTER dual-lane graceful close contract tests.
//  Verifies that when a peer closes and the receiver observes Completion EOF
//  first, Completion closes immediately while Application keeps receiving up
//  to its own EOF or the one-second network drain bound, and messages already
//  queued in the pipe remain readable until another pipe is selected for the
//  same Routing-Id.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <boost/asio.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace
{
namespace net = boost::asio;
typedef net::ip::tcp tcp;
typedef std::chrono::steady_clock steady;

const int step_deadline_ms = 5000;
const int recv_deadline_ms = 1500;
const int close_linger_ms = 1000;
const int early_close_probe_ms = 200;
const int late_pull_delay_ms = 1200;
const int immediate_limit_ms = 600;
const int drain_upper_bound_ms = 2500;
const size_t warmup_payload_size = 4096;
const size_t direct_iterations = 50;
const size_t relayed_repeat_iterations = 50;

int elapsed_ms (steady::time_point since_)
{
    return static_cast<int> (
      std::chrono::duration_cast<std::chrono::milliseconds> (steady::now () - since_).count ());
}

bool is_disconnect_submit_result (zlink_submit_result_t rc_)
{
    return rc_ == ZLINK_SUBMIT_NOT_CONNECTED || rc_ == ZLINK_SUBMIT_NOT_FOUND;
}

void set_int (void *socket_, zlink_option_t option_, int value_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (socket_, option_, &value_, sizeof (value_)));
}

void set_text (void *socket_, zlink_option_t option_, const std::string &value_)
{
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, option_, value_.data (), value_.size ()));
}

void make_rid (const char *text_, zlink_routing_id_t *out_)
{
    memset (out_, 0, sizeof (*out_));
    const size_t len = strlen (text_);
    TEST_ASSERT_LESS_OR_EQUAL_UINT (sizeof (out_->data), len);
    out_->size = static_cast<uint8_t> (len);
    memcpy (out_->data, text_, len);
}

void configure_tls_server (void *socket_, const tls_test_files_t &files_)
{
    set_text (socket_, ZLINK_OPT_TLS_CERT, files_.server_cert);
    set_text (socket_, ZLINK_OPT_TLS_KEY, files_.server_key);
}

void configure_tls_client (void *socket_, const tls_test_files_t &files_)
{
    set_text (socket_, ZLINK_OPT_TLS_CA, files_.ca_cert);
    set_text (socket_, ZLINK_OPT_TLS_HOSTNAME, "localhost");
    set_int (socket_, ZLINK_OPT_TLS_TRUST_SYSTEM, 0);
}

void send_data_msg (void *socket_, const zlink_routing_id_t &target_, const char *payload_,
                    size_t size_)
{
    zlink_msg_t msg;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&msg, size_));
    memcpy (zlink_msg_data (&msg), payload_, size_);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           zlink_send_rid (socket_, &target_, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                           NULL, NULL));
}

void send_request_msg (void *socket_, const zlink_routing_id_t &target_, const char *payload_,
                       size_t size_)
{
    zlink_msg_t msg;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&msg, size_));
    memcpy (zlink_msg_data (&msg), payload_, size_);
    zlink_completion_id_t id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           zlink_request (socket_, &target_, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                          5000, NULL, &id));
}

bool send_warmup_until_ready (void *sender_, const zlink_routing_id_t &target_)
{
    const std::string payload (warmup_payload_size, 'w');
    const steady::time_point start = steady::now ();
    while (elapsed_ms (start) < step_deadline_ms) {
        zlink_msg_t msg;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&msg, payload.size ()));
        memcpy (zlink_msg_data (&msg), payload.data (), payload.size ());
        const zlink_submit_result_t rc =
          zlink_send_rid (sender_, &target_, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
        if (rc == ZLINK_SUBMIT_OK)
            return true;
        msleep (1);
    }
    return false;
}

struct received_item_t
{
    bool is_request;
    zlink_reply_token_t token;
    std::string payload;
    zlink_routing_id_t source;
};

int recv_one (void *router_, received_item_t *out_, int *errno_out_)
{
    zlink_msg_t part;
    if (zlink_msg_init (&part) != 0) {
        if (errno_out_)
            *errno_out_ = zlink_errno ();
        return -1;
    }
    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    size_t count = 0;
    const zlink_recv_result_t rc =
      zlink_router_recv (router_, &source, &token, &part, 1, &count, ZLINK_RECV_FLAGS_NONE);
    if (rc != ZLINK_RECV_OK) {
        if (errno_out_)
            *errno_out_ = zlink_errno ();
        zlink_msg_close (&part);
        return -1;
    }
    out_->is_request = token != 0;
    out_->token = token;
    out_->source = *source;
    out_->payload.assign (static_cast<const char *> (zlink_msg_data (&part)),
                          zlink_msg_size (&part));
    zlink_msg_close (&part);
    return 0;
}

//  Transparent TCP relay between a dialer ROUTER and a listener ROUTER.
//  Forwards opaque stream bytes so the same relay drives tcp, tls, ws, and wss.
class dual_lane_relay_t
{
  public:
    dual_lane_relay_t (const std::string &listener_endpoint_, bool dialer_is_sender_,
                       const std::string &scheme_ = "tcp", bool allow_reconnect_links_ = false) :
        _work (net::make_work_guard (_io)),
        _dialer_is_sender (dialer_is_sender_),
        _allow_reconnect_links (allow_reconnect_links_),
        _total_accepted (0),
        _has_reconnect (false),
        _hold_app_bytes (false),
        _hold_app_eof (false),
        _app (NULL),
        _comp (NULL),
        _sender_comp_eof (false),
        _receiver_comp_ended (false),
        _receiver_app_ended_while_held (false),
        _receiver_app_ended_ever (false),
        _sender_app_eof (false),
        _app_eof_forwarded (false),
        _release_writing (false)
    {
        const char *const colon = strrchr (listener_endpoint_.c_str (), ':');
        TEST_ASSERT_NOT_NULL (colon);
        _listener_ep = tcp::endpoint (net::ip::address_v4::loopback (),
                                      static_cast<unsigned short> (atoi (colon + 1)));
        _acceptor.reset (
          new tcp::acceptor (_io, tcp::endpoint (net::ip::address_v4::loopback (), 0)));
        _endpoint =
          scheme_ + "://127.0.0.1:" + std::to_string (_acceptor->local_endpoint ().port ());
        accept_next ();
        _thread = std::thread ([this] () { _io.run (); });
    }

    ~dual_lane_relay_t ()
    {
        _io.stop ();
        _thread.join ();
    }

    const std::string &endpoint () const { return _endpoint; }

    struct snapshot_t
    {
        size_t link_count;
        size_t total_accepted;
        bool has_reconnect;
        size_t held_app_bytes;
        bool sender_comp_eof;
        bool receiver_comp_ended;
        bool receiver_app_ended_while_held;
        bool receiver_app_ended_ever;
        bool sender_app_eof;
        steady::time_point first_reconnect_time;
        steady::time_point receiver_comp_end_time;
        steady::time_point receiver_app_end_time;
        std::string setup_error;
        std::string release_write_error;
        std::string receiver_app_end_error;
        std::string receiver_comp_end_error;
    };

    void hold_application_from_sender ()
    {
        run ([this] () {
            TEST_ASSERT_EQUAL_UINT (2, _links.size ());
            link_t *a = _links[0].get ();
            link_t *b = _links[1].get ();
            const size_t a_sent = _dialer_is_sender ? a->from_dialer : a->from_listener;
            const size_t b_sent = _dialer_is_sender ? b->from_dialer : b->from_listener;
            if (a_sent >= b_sent) {
                _app = a;
                _comp = b;
            } else {
                _app = b;
                _comp = a;
            }
            _hold_app_bytes = true;
            _hold_app_eof = true;
        });
    }

    void release_application_bytes_only ()
    {
        run ([this] () {
            _hold_app_bytes = false;
            flush_held_app ();
        });
    }

    void release_application_eof ()
    {
        run ([this] () {
            _hold_app_eof = false;
            flush_held_app ();
        });
    }

    void release_application_from_sender ()
    {
        run ([this] () {
            _hold_app_bytes = false;
            _hold_app_eof = false;
            flush_held_app ();
        });
    }

    void set_hold_receiver_output (bool hold_)
    {
        run ([this, hold_] () {
            for (size_t i = 0; i != _links.size (); ++i)
                _links[i]->hold_from_receiver = hold_;
        });
    }

    void reset_completion_with_rst ()
    {
        run ([this] () {
            TEST_ASSERT_NOT_NULL (_comp);
            boost::system::error_code ec;
            receiver_sock (_comp)->set_option (tcp::socket::linger (true, 0), ec);
            receiver_sock (_comp)->close (ec);
        });
    }

    void corrupt_completion_and_flush ()
    {
        run ([this] () {
            TEST_ASSERT_NOT_NULL (_comp);
            static const unsigned char bogus[] = {0xff, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef,
                                                  0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08};
            boost::system::error_code ec;
            net::write (*receiver_sock (_comp), net::buffer (bogus, sizeof (bogus)), ec);
        });
    }

    void forward_completion_fin_only ()
    {
        run ([this] () {
            TEST_ASSERT_NOT_NULL (_comp);
            boost::system::error_code ignored;
            receiver_sock (_comp)->shutdown (tcp::socket::shutdown_send, ignored);
        });
    }

    snapshot_t snapshot ()
    {
        snapshot_t s = {};
        run ([this, &s] () {
            s.link_count = _links.size ();
            s.total_accepted = _total_accepted;
            s.has_reconnect = _has_reconnect;
            s.held_app_bytes = _held_app.size ();
            s.sender_comp_eof = _sender_comp_eof;
            s.receiver_comp_ended = _receiver_comp_ended;
            s.receiver_app_ended_while_held = _receiver_app_ended_while_held;
            s.receiver_app_ended_ever = _receiver_app_ended_ever;
            s.sender_app_eof = _sender_app_eof;
            s.first_reconnect_time = _first_reconnect_time;
            s.receiver_comp_end_time = _receiver_comp_end_time;
            s.receiver_app_end_time = _receiver_app_end_time;
            s.setup_error = _setup_error;
            s.release_write_error = _release_write_error;
            s.receiver_app_end_error = _receiver_app_end_error;
            s.receiver_comp_end_error = _receiver_comp_end_error;
        });
        return s;
    }

  private:
    struct link_t
    {
        explicit link_t (net::io_context &io_) :
            dialer (io_),
            listener (io_),
            from_dialer (0),
            from_listener (0),
            hold_from_receiver (false)
        {
        }
        tcp::socket dialer;
        tcp::socket listener;
        size_t from_dialer;
        size_t from_listener;
        bool hold_from_receiver;
        char d_buf[16 * 1024];
        char l_buf[16 * 1024];
    };

    tcp::socket *sender_sock (link_t *link_)
    {
        return _dialer_is_sender ? &link_->dialer : &link_->listener;
    }

    tcp::socket *receiver_sock (link_t *link_)
    {
        return _dialer_is_sender ? &link_->listener : &link_->dialer;
    }

    template <typename fn_t> void run (fn_t fn_)
    {
        const std::shared_ptr<std::promise<void> > done = std::make_shared<std::promise<void> > ();
        net::post (_io, [&fn_, done] () {
            fn_ ();
            done->set_value ();
        });
        done->get_future ().wait ();
    }

    void accept_next ()
    {
        const std::shared_ptr<link_t> link = std::make_shared<link_t> (_io);
        _acceptor->async_accept (link->dialer, [this, link] (const boost::system::error_code &ec_) {
            if (ec_)
                return;
            ++_total_accepted;
            if (_total_accepted == 3 && !_has_reconnect) {
                _has_reconnect = true;
                _first_reconnect_time = steady::now ();
            }
            accept_next ();
            if (!_allow_reconnect_links && _links.size () >= 2) {
                boost::system::error_code ignored;
                link->dialer.close (ignored);
                return;
            }
            boost::system::error_code ec;
            link->listener.connect (_listener_ep, ec);
            if (ec) {
                if (_setup_error.empty ())
                    _setup_error = "connect listener: " + ec.message ();
                boost::system::error_code ignored;
                link->dialer.close (ignored);
                return;
            }
            boost::system::error_code ignored;
            link->dialer.set_option (tcp::no_delay (true), ignored);
            link->listener.set_option (tcp::no_delay (true), ignored);
            _links.push_back (link);
            read_from_sender (link.get ());
            read_from_receiver (link.get ());
        });
    }

    void read_from_sender (link_t *link_)
    {
        char *buf = _dialer_is_sender ? link_->d_buf : link_->l_buf;
        const size_t cap = sizeof (link_->d_buf);
        sender_sock (link_)->async_read_some (
          net::buffer (buf, cap),
          [this, link_, buf] (const boost::system::error_code &ec_, size_t bytes_) {
              if (ec_) {
                  if (link_ == _comp) {
                      _sender_comp_eof = true;
                      boost::system::error_code ignored;
                      receiver_sock (link_)->shutdown (tcp::socket::shutdown_send, ignored);
                  } else if (link_ == _app) {
                      _sender_app_eof = true;
                      if (!_hold_app_eof && !_hold_app_bytes && !_release_writing
                          && _held_app.empty () && !_app_eof_forwarded) {
                          _app_eof_forwarded = true;
                          boost::system::error_code ignored;
                          receiver_sock (link_)->shutdown (tcp::socket::shutdown_send, ignored);
                      }
                  } else {
                      boost::system::error_code ignored;
                      receiver_sock (link_)->shutdown (tcp::socket::shutdown_send, ignored);
                  }
                  return;
              }
              if (_dialer_is_sender)
                  link_->from_dialer += bytes_;
              else
                  link_->from_listener += bytes_;

              if (link_ == _app && (_hold_app_bytes || _release_writing || !_held_app.empty ())) {
                  _held_app.insert (_held_app.end (), buf, buf + bytes_);
                  if (!_hold_app_bytes && !_release_writing)
                      flush_held_app ();
                  read_from_sender (link_);
                  return;
              }

              net::async_write (*receiver_sock (link_), net::buffer (buf, bytes_),
                                [this, link_] (const boost::system::error_code &wec_, size_t) {
                                    if (wec_)
                                        return;
                                    read_from_sender (link_);
                                });
          });
    }

    void flush_held_app ()
    {
        if (!_app || _release_writing || _hold_app_bytes)
            return;
        if (_held_app.empty ()) {
            if (_sender_app_eof && !_hold_app_eof && !_app_eof_forwarded) {
                _app_eof_forwarded = true;
                boost::system::error_code ignored;
                receiver_sock (_app)->shutdown (tcp::socket::shutdown_send, ignored);
            }
            return;
        }
        _release_writing = true;
        _writing_app.swap (_held_app);
        net::async_write (
          *receiver_sock (_app), net::buffer (_writing_app),
          [this] (const boost::system::error_code &ec_, size_t) {
              _writing_app.clear ();
              _release_writing = false;
              if (ec_) {
                  if (_release_write_error.empty ())
                      _release_write_error = ec_.message ();
                  return;
              }
              flush_held_app ();
          });
    }

    void read_from_receiver (link_t *link_)
    {
        char *buf = _dialer_is_sender ? link_->l_buf : link_->d_buf;
        const size_t cap = sizeof (link_->l_buf);
        receiver_sock (link_)->async_read_some (
          net::buffer (buf, cap),
          [this, link_, buf] (const boost::system::error_code &ec_, size_t bytes_) {
              if (ec_) {
                  if (link_ == _comp) {
                      _receiver_comp_ended = true;
                      _receiver_comp_end_time = steady::now ();
                      _receiver_comp_end_error = ec_.message ();
                  } else if (link_ == _app) {
                      if (!_receiver_app_ended_ever)
                          _receiver_app_end_time = steady::now ();
                      _receiver_app_ended_ever = true;
                      if (_hold_app_bytes || _hold_app_eof)
                          _receiver_app_ended_while_held = true;
                      if (_receiver_app_end_error.empty ())
                          _receiver_app_end_error = ec_.message ();
                  }
                  if (!link_->hold_from_receiver) {
                      boost::system::error_code ignored;
                      sender_sock (link_)->shutdown (tcp::socket::shutdown_send, ignored);
                  }
                  return;
              }
              if (!_dialer_is_sender)
                  link_->from_dialer += bytes_;
              else
                  link_->from_listener += bytes_;
              if (link_->hold_from_receiver) {
                  read_from_receiver (link_);
                  return;
              }
              net::async_write (*sender_sock (link_), net::buffer (buf, bytes_),
                                [this, link_] (const boost::system::error_code &wec_, size_t) {
                                    if (wec_)
                                        return;
                                    read_from_receiver (link_);
                                });
          });
    }

    net::io_context _io;
    net::executor_work_guard<net::io_context::executor_type> _work;
    std::unique_ptr<tcp::acceptor> _acceptor;
    tcp::endpoint _listener_ep;
    std::string _endpoint;
    bool _dialer_is_sender;
    bool _allow_reconnect_links;
    size_t _total_accepted;
    bool _has_reconnect;
    std::vector<std::shared_ptr<link_t> > _links;
    bool _hold_app_bytes;
    bool _hold_app_eof;
    link_t *_app;
    link_t *_comp;
    std::vector<char> _held_app;
    std::vector<char> _writing_app;
    bool _sender_comp_eof;
    bool _receiver_comp_ended;
    bool _receiver_app_ended_while_held;
    bool _receiver_app_ended_ever;
    bool _sender_app_eof;
    bool _app_eof_forwarded;
    bool _release_writing;
    steady::time_point _first_reconnect_time;
    steady::time_point _receiver_comp_end_time;
    steady::time_point _receiver_app_end_time;
    std::string _setup_error;
    std::string _release_write_error;
    std::string _receiver_app_end_error;
    std::string _receiver_comp_end_error;
    std::thread _thread;
};

struct expected_msg_t
{
    bool is_request;
    const char *payload;
};

const expected_msg_t mixed_batch[] = {
  {false, "send-1"},
  {true, "req-1"},
  {false, "send-2"},
  {true, "req-2"},
};

struct router_pair_t
{
    void *listener_ctx = NULL;
    void *dialer_ctx = NULL;
    void *listener = NULL;
    void *dialer = NULL;
    void *sender_ctx = NULL;
    void *receiver_ctx = NULL;
    void *sender = NULL;
    void *receiver = NULL;
    bool dialer_is_sender = false;
    zlink_routing_id_t listener_rid = {};
    zlink_routing_id_t dialer_rid = {};
    zlink_routing_id_t sender_rid = {};
    zlink_routing_id_t target_rid = {};
    std::string listener_endpoint;
    std::unique_ptr<dual_lane_relay_t> relay;
    bool use_tls = false;
    tls_test_files_t files;
};

//  File-scope cleanup registry with heap ownership so Unity longjmp failures
//  never dereference unwound stack objects or leak handles/threads/files.
struct active_cleanup_t
{
    std::unique_ptr<router_pair_t> pair;
    std::unique_ptr<std::thread> sender_term;
    void *extra_socket = NULL;
    void *extra_ctx = NULL;
    tls_test_files_t extra_tls;
    void *direct_listener = NULL;
    void *direct_dialer = NULL;
    void *direct_listener_ctx = NULL;
    void *direct_dialer_ctx = NULL;
};

active_cleanup_t g_cleanup;

void cleanup_socket_and_ctx (void **socket_, void **ctx_)
{
    if (socket_ && *socket_) {
        const int zero = 0;
        zlink_set_option (*socket_, ZLINK_OPT_LINGER, &zero, sizeof (zero));
        zlink_close (*socket_);
        *socket_ = NULL;
    }
    if (ctx_ && *ctx_) {
        zlink_ctx_term (*ctx_);
        *ctx_ = NULL;
    }
}

void join_sender_term ()
{
    if (g_cleanup.sender_term) {
        if (g_cleanup.sender_term->joinable ())
            g_cleanup.sender_term->join ();
        g_cleanup.sender_term.reset ();
    }
}

void clear_sender_socket_slot (router_pair_t *p_)
{
    if (p_->dialer_is_sender)
        p_->dialer = NULL;
    else
        p_->listener = NULL;
    p_->sender = NULL;
}

void clear_sender_ctx_slot (router_pair_t *p_)
{
    if (p_->dialer_is_sender)
        p_->dialer_ctx = NULL;
    else
        p_->listener_ctx = NULL;
    p_->sender_ctx = NULL;
}

void clear_receiver_socket_slot (router_pair_t *p_)
{
    if (p_->dialer_is_sender)
        p_->listener = NULL;
    else
        p_->dialer = NULL;
    p_->receiver = NULL;
}

void clear_receiver_ctx_slot (router_pair_t *p_)
{
    if (p_->dialer_is_sender)
        p_->listener_ctx = NULL;
    else
        p_->dialer_ctx = NULL;
    p_->receiver_ctx = NULL;
}

void begin_sender_close_async (router_pair_t *p_)
{
    void *const sender = p_->sender;
    void *const sender_ctx = p_->sender_ctx;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (sender));
    clear_sender_socket_slot (p_);
    clear_sender_ctx_slot (p_);
    g_cleanup.sender_term.reset (
      new std::thread ([sender_ctx] () { zlink_ctx_term (sender_ctx); }));
}

void close_sender_sync (router_pair_t *p_)
{
    void *const sender = p_->sender;
    void *const sender_ctx = p_->sender_ctx;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (sender));
    clear_sender_socket_slot (p_);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (sender_ctx));
    clear_sender_ctx_slot (p_);
}

void close_receiver_sync (router_pair_t *p_)
{
    void *const receiver = p_->receiver;
    void *const receiver_ctx = p_->receiver_ctx;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (receiver));
    clear_receiver_socket_slot (p_);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (receiver_ctx));
    clear_receiver_ctx_slot (p_);
}

void cleanup_relayed_pair ()
{
    router_pair_t *const p = g_cleanup.pair.get ();
    if (!p) {
        join_sender_term ();
        return;
    }
    void **const sender_sock_slot = p->dialer_is_sender ? &p->dialer : &p->listener;
    void **const sender_ctx_slot = p->dialer_is_sender ? &p->dialer_ctx : &p->listener_ctx;
    void **const receiver_sock_slot = p->dialer_is_sender ? &p->listener : &p->dialer;
    void **const receiver_ctx_slot = p->dialer_is_sender ? &p->listener_ctx : &p->dialer_ctx;
    if (*sender_sock_slot) {
        const int zero = 0;
        zlink_set_option (*sender_sock_slot, ZLINK_OPT_LINGER, &zero, sizeof (zero));
        zlink_close (*sender_sock_slot);
        *sender_sock_slot = NULL;
    }
    if (*receiver_sock_slot) {
        zlink_close (*receiver_sock_slot);
        *receiver_sock_slot = NULL;
    }
    if (*sender_ctx_slot) {
        zlink_ctx_term (*sender_ctx_slot);
        *sender_ctx_slot = NULL;
    }
    if (*receiver_ctx_slot) {
        zlink_ctx_term (*receiver_ctx_slot);
        *receiver_ctx_slot = NULL;
    }
    p->sender = NULL;
    p->receiver = NULL;
    p->sender_ctx = NULL;
    p->receiver_ctx = NULL;
    join_sender_term ();
    p->relay.reset ();
    if (p->use_tls && !p->files.dir.empty ()) {
        cleanup_tls_test_files (p->files);
        p->files.dir.clear ();
    }
    g_cleanup.pair.reset ();
}

void run_active_cleanup ()
{
    if (g_cleanup.extra_socket || g_cleanup.extra_ctx)
        cleanup_socket_and_ctx (&g_cleanup.extra_socket, &g_cleanup.extra_ctx);
    cleanup_relayed_pair ();
    cleanup_socket_and_ctx (&g_cleanup.direct_listener, &g_cleanup.direct_listener_ctx);
    cleanup_socket_and_ctx (&g_cleanup.direct_dialer, &g_cleanup.direct_dialer_ctx);
    if (!g_cleanup.extra_tls.dir.empty ()) {
        cleanup_tls_test_files (g_cleanup.extra_tls);
        g_cleanup.extra_tls.dir.clear ();
    }
}

router_pair_t *setup_relayed_pair (const char *scheme_, bool dialer_is_sender_,
                                   int sender_linger_, int receiver_linger_,
                                   bool allow_reconnect_links_ = false,
                                   int reconnect_ivl_ms_ = 20)
{
    g_cleanup.pair.reset (new router_pair_t ());
    router_pair_t *const p_ = g_cleanup.pair.get ();
    p_->dialer_is_sender = dialer_is_sender_;
    p_->use_tls = strcmp (scheme_, "tls") == 0 || strcmp (scheme_, "wss") == 0;
    p_->listener_ctx = zlink_ctx_new ();
    p_->dialer_ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (p_->listener_ctx);
    TEST_ASSERT_NOT_NULL (p_->dialer_ctx);

    p_->listener = zlink_socket (p_->listener_ctx, ZLINK_SOCKET_ROUTER);
    p_->dialer = zlink_socket (p_->dialer_ctx, ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_NOT_NULL (p_->listener);
    TEST_ASSERT_NOT_NULL (p_->dialer);

    make_rid ("listener", &p_->listener_rid);
    make_rid ("dialer", &p_->dialer_rid);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (p_->listener, "listener", 8));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (p_->dialer, "dialer", 6));

    p_->sender = dialer_is_sender_ ? p_->dialer : p_->listener;
    p_->receiver = dialer_is_sender_ ? p_->listener : p_->dialer;
    p_->sender_ctx = dialer_is_sender_ ? p_->dialer_ctx : p_->listener_ctx;
    p_->receiver_ctx = dialer_is_sender_ ? p_->listener_ctx : p_->dialer_ctx;
    p_->sender_rid = dialer_is_sender_ ? p_->dialer_rid : p_->listener_rid;
    p_->target_rid = dialer_is_sender_ ? p_->listener_rid : p_->dialer_rid;

    if (p_->use_tls) {
        p_->files = make_tls_test_files ();
        configure_tls_server (p_->listener, p_->files);
        configure_tls_client (p_->dialer, p_->files);
    }

    set_int (p_->sender, ZLINK_OPT_LINGER, sender_linger_);
    set_int (p_->receiver, ZLINK_OPT_LINGER, receiver_linger_);
    set_int (p_->dialer, ZLINK_OPT_RECONNECT_IVL, reconnect_ivl_ms_);
    set_int (p_->receiver, ZLINK_OPT_RCVTIMEO, step_deadline_ms);

    const std::string bind_addr = std::string (scheme_) + "://127.0.0.1:*";
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (p_->listener, bind_addr.c_str ()));
    char endpoint[256];
    size_t ep_size = sizeof (endpoint);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (p_->listener, ZLINK_OPT_LAST_ENDPOINT, endpoint, &ep_size));
    p_->listener_endpoint = endpoint;

    p_->relay.reset (new dual_lane_relay_t (p_->listener_endpoint, dialer_is_sender_, scheme_,
                                            allow_reconnect_links_));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (p_->dialer, p_->relay->endpoint ().c_str ()));

    TEST_ASSERT_TRUE_MESSAGE (send_warmup_until_ready (p_->sender, p_->target_rid),
                              "warm-up send failed before deadline");
    received_item_t warmup;
    TEST_ASSERT_EQUAL_INT (0, recv_one (p_->receiver, &warmup, NULL));
    TEST_ASSERT_FALSE (warmup.is_request);
    TEST_ASSERT_EQUAL_UINT (warmup_payload_size, warmup.payload.size ());

    const steady::time_point start = steady::now ();
    while (p_->relay->snapshot ().link_count < 2 && elapsed_ms (start) < step_deadline_ms)
        msleep (1);
    TEST_ASSERT_EQUAL_UINT (2, p_->relay->snapshot ().link_count);
    return p_;
}

void wait_completion_eof_processed (dual_lane_relay_t *relay_)
{
    const steady::time_point start = steady::now ();
    while (elapsed_ms (start) < step_deadline_ms) {
        const dual_lane_relay_t::snapshot_t snap = relay_->snapshot ();
        if (snap.sender_comp_eof && snap.receiver_comp_ended && snap.held_app_bytes > 0)
            return;
        msleep (1);
    }
}

void run_completion_eof_first_case (const char *scheme_, bool dialer_is_sender_,
                                    bool late_pull_over_1s_, bool verify_during_drain_ops_)
{
    if (!zlink_has (scheme_))
        TEST_IGNORE_MESSAGE ("transport unavailable");

    router_pair_t *const p =
      setup_relayed_pair (scheme_, dialer_is_sender_, close_linger_ms, 0);
    p->relay->hold_application_from_sender ();

    for (size_t i = 0; i != sizeof (mixed_batch) / sizeof (mixed_batch[0]); ++i) {
        if (mixed_batch[i].is_request)
            send_request_msg (p->sender, p->target_rid, mixed_batch[i].payload,
                              strlen (mixed_batch[i].payload));
        else
            send_data_msg (p->sender, p->target_rid, mixed_batch[i].payload,
                           strlen (mixed_batch[i].payload));
    }

    begin_sender_close_async (p);

    wait_completion_eof_processed (p->relay.get ());

    const steady::time_point probe_start = steady::now ();
    while (elapsed_ms (probe_start) < early_close_probe_ms) {
        if (p->relay->snapshot ().receiver_app_ended_while_held)
            break;
        msleep (1);
    }

    const dual_lane_relay_t::snapshot_t snap = p->relay->snapshot ();
    if (verify_during_drain_ops_) {
        // Release only the Application bytes while holding Application EOF so
        // the checks below run strictly inside the active drain window.
        p->relay->release_application_bytes_only ();
    } else {
        p->relay->release_application_from_sender ();
    }

    if (late_pull_over_1s_)
        msleep (late_pull_delay_ms);

    set_int (p->receiver, ZLINK_OPT_RCVTIMEO, recv_deadline_ms);
    const size_t expected_count = sizeof (mixed_batch) / sizeof (mixed_batch[0]);
    std::vector<received_item_t> received;
    int first_recv_errno = 0;
    for (size_t i = 0; i != expected_count; ++i) {
        received_item_t item;
        int err = 0;
        if (recv_one (p->receiver, &item, &err) != 0) {
            first_recv_errno = err;
            break;
        }
        received.push_back (std::move (item));
    }

    bool during_drain_checks_ok = true;
    std::string during_drain_detail;
    if (verify_during_drain_ops_) {
        // While Application EOF is still held, dialer must not have started reconnecting.
        if (!dialer_is_sender_ && p->relay->snapshot ().total_accepted != 2) {
            during_drain_checks_ok = false;
            during_drain_detail += " early_dialer_reconnect="
                                   + std::to_string (p->relay->snapshot ().total_accepted);
        }

        // Exact disconnect error for new DONTWAIT send, DONTWAIT request,
        // and blocking request (which fails immediately with NOT_FOUND).
        zlink_msg_t s_msg;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&s_msg, 3));
        memcpy (zlink_msg_data (&s_msg), "new", 3);
        const zlink_submit_result_t s_rc =
          zlink_send_rid (p->receiver, &p->sender_rid, &s_msg, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL,
                          NULL);
        if (!is_disconnect_submit_result (s_rc)) {
            during_drain_checks_ok = false;
            during_drain_detail += " send_dontwait_rc=" + std::to_string (static_cast<int> (s_rc));
        }

        zlink_msg_t r_msg;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&r_msg, 3));
        memcpy (zlink_msg_data (&r_msg), "req", 3);
        zlink_completion_id_t id = 0;
        const zlink_submit_result_t r_rc =
          zlink_request (p->receiver, &p->sender_rid, &r_msg, 1, ZLINK_SEND_FLAGS_DONTWAIT, 5000,
                         NULL, &id);
        if (!is_disconnect_submit_result (r_rc)) {
            during_drain_checks_ok = false;
            during_drain_detail += " request_dontwait_rc=" + std::to_string (static_cast<int> (r_rc));
        }

        const steady::time_point block_req_start = steady::now ();
        zlink_msg_t br_msg;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&br_msg, 3));
        memcpy (zlink_msg_data (&br_msg), "brk", 3);
        set_int (p->receiver, ZLINK_OPT_SNDTIMEO, 2000);
        zlink_completion_id_t bid = 0;
        const zlink_submit_result_t br_rc =
          zlink_request (p->receiver, &p->sender_rid, &br_msg, 1, ZLINK_SEND_FLAGS_NONE, 5000, NULL,
                         &bid);
        const int block_req_ms = elapsed_ms (block_req_start);
        if (br_rc != ZLINK_SUBMIT_NOT_FOUND || block_req_ms >= immediate_limit_ms) {
            during_drain_checks_ok = false;
            during_drain_detail += " request_blocking_rc="
                                   + std::to_string (static_cast<int> (br_rc))
                                   + " ms=" + std::to_string (block_req_ms);
        }

        // Reply to every request received during the active drain must fail immediately.
        for (size_t i = 0; i != received.size (); ++i) {
            if (!received[i].is_request)
                continue;
            const steady::time_point reply_start = steady::now ();
            zlink_msg_t reply;
            TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&reply, 2));
            memcpy (zlink_msg_data (&reply), "ok", 2);
            const zlink_submit_result_t reply_rc =
              zlink_reply (p->receiver, &received[i].source, received[i].token, &reply, 1);
            const int reply_ms = elapsed_ms (reply_start);
            if (!is_disconnect_submit_result (reply_rc) || reply_ms >= immediate_limit_ms) {
                during_drain_checks_ok = false;
                during_drain_detail +=
                  " reply_rc=" + std::to_string (static_cast<int> (reply_rc))
                  + " ms=" + std::to_string (reply_ms);
            }
        }

        p->relay->release_application_eof ();
    }

    const zlink_routing_id_t expected_sender_rid = p->sender_rid;
    const dual_lane_relay_t::snapshot_t after = p->relay->snapshot ();
    cleanup_relayed_pair ();

    TEST_ASSERT_TRUE_MESSAGE (snap.setup_error.empty (), snap.setup_error.c_str ());
    TEST_ASSERT_TRUE_MESSAGE (snap.sender_comp_eof, "completion EOF not observed from sender");
    TEST_ASSERT_TRUE_MESSAGE (snap.receiver_comp_ended,
                              "receiver did not close completion connection");
    TEST_ASSERT_GREATER_THAN_UINT64 (0, snap.held_app_bytes);
    TEST_ASSERT_FALSE_MESSAGE (snap.receiver_app_ended_while_held,
                               "receiver closed application connection before application bytes "
                               "arrived");
    TEST_ASSERT_TRUE_MESSAGE (during_drain_checks_ok, during_drain_detail.c_str ());
    TEST_ASSERT_EQUAL_UINT_MESSAGE (
      expected_count, received.size (),
      ("held=" + std::to_string (snap.held_app_bytes)
       + " app_ever=" + std::to_string (after.receiver_app_ended_ever ? 1 : 0)
       + " app_err=" + after.receiver_app_end_error
       + " comp_err=" + snap.receiver_comp_end_error
       + " first_errno=" + std::to_string (first_recv_errno)
       + " release_err=" + after.release_write_error)
        .c_str ());
    for (size_t i = 0; i != expected_count; ++i) {
        TEST_ASSERT_EQUAL_INT (mixed_batch[i].is_request ? 1 : 0, received[i].is_request ? 1 : 0);
        TEST_ASSERT_EQUAL_STRING (mixed_batch[i].payload, received[i].payload.c_str ());
        TEST_ASSERT_EQUAL_UINT8 (expected_sender_rid.size, received[i].source.size);
        TEST_ASSERT_EQUAL_MEMORY (expected_sender_rid.data, received[i].source.data,
                                  expected_sender_rid.size);
    }
}

void run_missing_app_eof_case (bool dialer_is_sender_)
{
    router_pair_t *const p =
      setup_relayed_pair ("tcp", dialer_is_sender_, close_linger_ms, 0,
                          !dialer_is_sender_, 20);
    p->relay->hold_application_from_sender ();
    send_data_msg (p->sender, p->target_rid, "held", 4);

    const steady::time_point start = steady::now ();
    p->relay->forward_completion_fin_only ();

    dual_lane_relay_t::snapshot_t snap;
    while (elapsed_ms (start) < drain_upper_bound_ms) {
        snap = p->relay->snapshot ();
        if (snap.receiver_comp_ended && snap.receiver_app_ended_ever)
            break;
        msleep (10);
    }

    int app_after_comp_ms = 0;
    if (snap.receiver_comp_ended && snap.receiver_app_ended_ever) {
        app_after_comp_ms = static_cast<int> (
          std::chrono::duration_cast<std::chrono::milliseconds> (snap.receiver_app_end_time
                                                                 - snap.receiver_comp_end_time)
            .count ());
    }

    begin_sender_close_async (p);
    cleanup_relayed_pair ();

    TEST_ASSERT_TRUE (snap.receiver_comp_ended);
    TEST_ASSERT_TRUE (snap.receiver_app_ended_ever);
    TEST_ASSERT_GREATER_OR_EQUAL_INT (700, app_after_comp_ms);
    TEST_ASSERT_LESS_THAN_INT (drain_upper_bound_ms, app_after_comp_ms);
}

void run_direct_close_case (const char *scheme_, bool dialer_is_sender_)
{
    if (!zlink_has (scheme_))
        TEST_IGNORE_MESSAGE ("transport unavailable");

    const bool use_tls = strcmp (scheme_, "tls") == 0;
    const size_t batch_size = sizeof (mixed_batch) / sizeof (mixed_batch[0]);
    size_t failed_iters = 0;
    size_t total_received = 0;

    for (size_t iter = 0; iter != direct_iterations; ++iter) {
        void *listener_ctx = zlink_ctx_new ();
        void *dialer_ctx = zlink_ctx_new ();
        void *listener = zlink_socket (listener_ctx, ZLINK_SOCKET_ROUTER);
        void *dialer = zlink_socket (dialer_ctx, ZLINK_SOCKET_ROUTER);
        g_cleanup.direct_listener_ctx = listener_ctx;
        g_cleanup.direct_dialer_ctx = dialer_ctx;
        g_cleanup.direct_listener = listener;
        g_cleanup.direct_dialer = dialer;

        zlink_routing_id_t listener_rid;
        zlink_routing_id_t dialer_rid;
        make_rid ("listener", &listener_rid);
        make_rid ("dialer", &dialer_rid);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (listener, "listener", 8));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (dialer, "dialer", 6));

        if (use_tls) {
            g_cleanup.extra_tls = make_tls_test_files ();
            configure_tls_server (listener, g_cleanup.extra_tls);
            configure_tls_client (dialer, g_cleanup.extra_tls);
        }

        void *const sender = dialer_is_sender_ ? dialer : listener;
        void *const receiver = dialer_is_sender_ ? listener : dialer;
        void *const sender_ctx = dialer_is_sender_ ? dialer_ctx : listener_ctx;
        void *const receiver_ctx = dialer_is_sender_ ? listener_ctx : dialer_ctx;
        const zlink_routing_id_t &target_rid = dialer_is_sender_ ? listener_rid : dialer_rid;

        set_int (sender, ZLINK_OPT_LINGER, close_linger_ms);
        set_int (receiver, ZLINK_OPT_LINGER, 0);
        set_int (receiver, ZLINK_OPT_RCVTIMEO, step_deadline_ms);

        const std::string bind_addr = std::string (scheme_) + "://127.0.0.1:*";
        TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (listener, bind_addr.c_str ()));
        char endpoint[256];
        size_t ep_size = sizeof (endpoint);
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_get_option (listener, ZLINK_OPT_LAST_ENDPOINT, endpoint, &ep_size));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (dialer, endpoint));

        TEST_ASSERT_TRUE (send_warmup_until_ready (sender, target_rid));
        received_item_t warmup;
        TEST_ASSERT_EQUAL_INT (0, recv_one (receiver, &warmup, NULL));

        for (size_t i = 0; i != batch_size; ++i) {
            if (mixed_batch[i].is_request)
                send_request_msg (sender, target_rid, mixed_batch[i].payload,
                                  strlen (mixed_batch[i].payload));
            else
                send_data_msg (sender, target_rid, mixed_batch[i].payload,
                               strlen (mixed_batch[i].payload));
        }

        TEST_ASSERT_SUCCESS_ERRNO (zlink_close (sender));
        if (dialer_is_sender_)
            g_cleanup.direct_dialer = NULL;
        else
            g_cleanup.direct_listener = NULL;
        g_cleanup.sender_term.reset (
          new std::thread ([sender_ctx] () { zlink_ctx_term (sender_ctx); }));

        set_int (receiver, ZLINK_OPT_RCVTIMEO, 500);
        size_t got = 0;
        for (size_t i = 0; i != batch_size; ++i) {
            received_item_t item;
            if (recv_one (receiver, &item, NULL) != 0)
                break;
            ++got;
        }
        total_received += got;
        if (got != batch_size)
            ++failed_iters;

        zlink_close (receiver);
        zlink_ctx_term (receiver_ctx);
        join_sender_term ();
        g_cleanup.direct_listener = NULL;
        g_cleanup.direct_dialer = NULL;
        g_cleanup.direct_listener_ctx = NULL;
        g_cleanup.direct_dialer_ctx = NULL;
        if (use_tls && !g_cleanup.extra_tls.dir.empty ()) {
            cleanup_tls_test_files (g_cleanup.extra_tls);
            g_cleanup.extra_tls.dir.clear ();
        }
    }

    TEST_ASSERT_EQUAL_UINT_MESSAGE (0, failed_iters,
                                    ("received=" + std::to_string (total_received)).c_str ());
}

void run_relayed_repeat_case (bool dialer_is_sender_)
{
    for (size_t iter = 0; iter != relayed_repeat_iterations; ++iter) {
        router_pair_t *const p =
          setup_relayed_pair ("tcp", dialer_is_sender_, close_linger_ms, 0);
        p->relay->hold_application_from_sender ();

        for (size_t i = 0; i != sizeof (mixed_batch) / sizeof (mixed_batch[0]); ++i) {
            if (mixed_batch[i].is_request)
                send_request_msg (p->sender, p->target_rid, mixed_batch[i].payload,
                                  strlen (mixed_batch[i].payload));
            else
                send_data_msg (p->sender, p->target_rid, mixed_batch[i].payload,
                               strlen (mixed_batch[i].payload));
        }

        begin_sender_close_async (p);

        wait_completion_eof_processed (p->relay.get ());
        p->relay->release_application_from_sender ();

        set_int (p->receiver, ZLINK_OPT_RCVTIMEO, recv_deadline_ms);
        const size_t expected_count = sizeof (mixed_batch) / sizeof (mixed_batch[0]);
        size_t got = 0;
        bool matched = true;
        for (size_t i = 0; i != expected_count; ++i) {
            received_item_t item;
            if (recv_one (p->receiver, &item, NULL) != 0)
                break;
            if ((mixed_batch[i].is_request != item.is_request)
                || item.payload != mixed_batch[i].payload)
                matched = false;
            ++got;
        }
        cleanup_relayed_pair ();
        TEST_ASSERT_TRUE_MESSAGE (matched, ("mismatch iter=" + std::to_string (iter)).c_str ());
        TEST_ASSERT_EQUAL_UINT_MESSAGE (expected_count, got,
                                        ("iter=" + std::to_string (iter)).c_str ());
    }
}
}

void setUp ()
{
}

void tearDown ()
{
    run_active_cleanup ();
}

void test_tcp_completion_eof_first_dialer_sender ()
{
    run_completion_eof_first_case ("tcp", true, false, true);
}

void test_tcp_completion_eof_first_listener_sender ()
{
    run_completion_eof_first_case ("tcp", false, false, true);
}

void test_tls_completion_eof_first_dialer_sender ()
{
    run_completion_eof_first_case ("tls", true, false, true);
}

void test_tls_completion_eof_first_listener_sender ()
{
    run_completion_eof_first_case ("tls", false, false, true);
}

void test_ws_completion_eof_first_dialer_sender ()
{
    run_completion_eof_first_case ("ws", true, false, true);
}

void test_ws_completion_eof_first_listener_sender ()
{
    run_completion_eof_first_case ("ws", false, false, true);
}

void test_wss_completion_eof_first_dialer_sender ()
{
    run_completion_eof_first_case ("wss", true, false, true);
}

void test_wss_completion_eof_first_listener_sender ()
{
    run_completion_eof_first_case ("wss", false, false, true);
}

void test_late_pull_after_one_second_preserves_messages ()
{
    run_completion_eof_first_case ("tcp", true, true, false);
}

void test_linger_zero_does_not_wait ()
{
    router_pair_t *const p = setup_relayed_pair ("tcp", true, 0, 0);
    p->relay->hold_application_from_sender ();
    send_data_msg (p->sender, p->target_rid, "drop", 4);

    const steady::time_point start = steady::now ();
    close_sender_sync (p);
    const int took = elapsed_ms (start);
    cleanup_relayed_pair ();
    TEST_ASSERT_LESS_THAN_INT (immediate_limit_ms, took);
}

void test_pending_output_stops_input_after_one_second_expiry ()
{
    router_pair_t *const p = setup_relayed_pair ("tcp", true, close_linger_ms, 2500);
    p->relay->hold_application_from_sender ();

    // Stall receiver outbound writes on the relay so the engine retains pending
    // outbound data past the 1s inbound drain bound under linger > 1s.
    p->relay->set_hold_receiver_output (true);
    const std::string big (64 * 1024, 'x');
    for (int i = 0; i < 64; ++i) {
        zlink_msg_t msg;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&msg, big.size ()));
        memcpy (zlink_msg_data (&msg), big.data (), big.size ());
        const zlink_submit_result_t rc =
          zlink_send_rid (p->receiver, &p->sender_rid, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL,
                          NULL);
        if (rc != ZLINK_SUBMIT_OK)
            break;
    }

    p->relay->forward_completion_fin_only ();
    const steady::time_point comp_wait = steady::now ();
    while (!p->relay->snapshot ().receiver_comp_ended && elapsed_ms (comp_wait) < step_deadline_ms)
        msleep (1);
    const bool comp_ended = p->relay->snapshot ().receiver_comp_ended;

    // Wait past the 1s inbound drain bound, then send a late message from the
    // peer and confirm the receiver does not read it.
    msleep (late_pull_delay_ms);
    send_data_msg (p->sender, p->target_rid, "after-one-second", strlen ("after-one-second"));
    p->relay->release_application_bytes_only ();

    set_int (p->receiver, ZLINK_OPT_RCVTIMEO, 300);
    received_item_t late_item;
    int late_err = 0;
    const int late_rc = recv_one (p->receiver, &late_item, &late_err);

    p->relay->set_hold_receiver_output (false);
    p->relay->release_application_eof ();
    begin_sender_close_async (p);
    cleanup_relayed_pair ();

    TEST_ASSERT_TRUE (comp_ended);
    TEST_ASSERT_NOT_EQUAL_MESSAGE (
      0, late_rc, "receiver read data sent after the 1s drain bound expired");
}

void test_missing_application_eof_expires_within_one_second_listener ()
{
    run_missing_app_eof_case (true);
}

void test_missing_application_eof_expires_within_one_second_dialer ()
{
    run_missing_app_eof_case (false);
}

void test_dialer_reconnect_defers_and_preserves_linger_after_drain_expiry ()
{
    router_pair_t *const p = setup_relayed_pair ("tcp", false, close_linger_ms, 300, true, 20);
    p->relay->hold_application_from_sender ();

    // Send Completion FIN only while keeping Application open with no EOF.
    p->relay->forward_completion_fin_only ();
    const steady::time_point comp_wait = steady::now ();
    while (!p->relay->snapshot ().receiver_comp_ended && elapsed_ms (comp_wait) < step_deadline_ms)
        msleep (1);
    TEST_ASSERT_TRUE (p->relay->snapshot ().receiver_comp_ended);

    // Wait until both old Application drain ends and dialer reconnects.
    const steady::time_point exp_wait = steady::now ();
    while ((!p->relay->snapshot ().receiver_app_ended_ever
            || !p->relay->snapshot ().has_reconnect)
           && elapsed_ms (exp_wait) < drain_upper_bound_ms)
        msleep (10);
    const dual_lane_relay_t::snapshot_t after_expiry = p->relay->snapshot ();
    p->relay->release_application_from_sender ();

    const bool recovered_send = send_warmup_until_ready (p->receiver, p->sender_rid);
    received_item_t recovered;
    const int recovered_recv = recovered_send ? recv_one (p->sender, &recovered, NULL) : -1;

    // Verify linger on the reconnected dialer session was NOT stuck at 0.
    p->relay->set_hold_receiver_output (true);
    const steady::time_point close_start = steady::now ();
    close_receiver_sync (p);
    const int term_ms = elapsed_ms (close_start);

    cleanup_relayed_pair ();

    const std::string expiry_detail =
      "accepted_after=" + std::to_string (after_expiry.total_accepted)
      + " links_after=" + std::to_string (after_expiry.link_count)
      + " app_ended=" + std::to_string (after_expiry.receiver_app_ended_ever ? 1 : 0)
      + " has_reconnect=" + std::to_string (after_expiry.has_reconnect ? 1 : 0)
      + " app_err=" + after_expiry.receiver_app_end_error;
    TEST_ASSERT_TRUE_MESSAGE (after_expiry.receiver_app_ended_ever, expiry_detail.c_str ());
    TEST_ASSERT_TRUE_MESSAGE (after_expiry.has_reconnect, expiry_detail.c_str ());
    TEST_ASSERT_TRUE_MESSAGE (
      after_expiry.first_reconnect_time >= after_expiry.receiver_app_end_time,
      "dialer reconnected before old Application stopped receiving");
    TEST_ASSERT_TRUE_MESSAGE (recovered_send, expiry_detail.c_str ());
    TEST_ASSERT_EQUAL_INT_MESSAGE (0, recovered_recv, expiry_detail.c_str ());
    TEST_ASSERT_GREATER_OR_EQUAL_INT_MESSAGE (
      200, term_ms, "reconnected dialer lost its configured linger after drain expiry");
    TEST_ASSERT_LESS_THAN_INT (drain_upper_bound_ms, term_ms);
}

void test_same_rid_reconnect_discards_stale_records ()
{
    router_pair_t *const p = setup_relayed_pair ("tcp", true, close_linger_ms, 0);
    p->relay->hold_application_from_sender ();
    send_data_msg (p->sender, p->target_rid, "stale-before-handover",
                   strlen ("stale-before-handover"));

    p->relay->forward_completion_fin_only ();
    const steady::time_point comp_wait = steady::now ();
    while (!p->relay->snapshot ().receiver_comp_ended && elapsed_ms (comp_wait) < step_deadline_ms)
        msleep (1);
    TEST_ASSERT_TRUE (p->relay->snapshot ().receiver_comp_ended);

    // Deliver the stale message bytes onto the draining Application pipe without
    // reading them, keeping Application EOF held so drain remains active.
    p->relay->release_application_bytes_only ();
    msleep (80);

    // Connect a new ROUTER with the exact same Routing-Id directly to listener.
    void *new_ctx = zlink_ctx_new ();
    void *new_dialer = zlink_socket (new_ctx, ZLINK_SOCKET_ROUTER);
    g_cleanup.extra_ctx = new_ctx;
    g_cleanup.extra_socket = new_dialer;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (new_dialer, "dialer", 6));
    set_int (new_dialer, ZLINK_OPT_LINGER, 0);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (new_dialer, p->listener_endpoint.c_str ()));

    const steady::time_point reconnect_start = steady::now ();
    TEST_ASSERT_TRUE_MESSAGE (send_warmup_until_ready (new_dialer, p->target_rid),
                              "same-RID reconnect blocked during drain");
    const int reconnect_ms = elapsed_ms (reconnect_start);

    // Selecting the new pipe for the same RID must end the old Application drain.
    const steady::time_point end_wait = steady::now ();
    while (!p->relay->snapshot ().receiver_app_ended_ever
           && elapsed_ms (end_wait) < immediate_limit_ms)
        msleep (1);
    const bool old_app_ended = p->relay->snapshot ().receiver_app_ended_ever;

    send_data_msg (new_dialer, p->target_rid, "fresh-after-handover",
                   strlen ("fresh-after-handover"));

    bool saw_stale = false;
    bool saw_fresh = false;
    set_int (p->receiver, ZLINK_OPT_RCVTIMEO, 500);
    for (int i = 0; i < 4; ++i) {
        received_item_t msg;
        if (recv_one (p->receiver, &msg, NULL) != 0)
            break;
        if (msg.payload == "stale-before-handover")
            saw_stale = true;
        else if (msg.payload == "fresh-after-handover")
            saw_fresh = true;
    }

    cleanup_socket_and_ctx (&g_cleanup.extra_socket, &g_cleanup.extra_ctx);
    begin_sender_close_async (p);
    cleanup_relayed_pair ();

    TEST_ASSERT_LESS_THAN_INT (immediate_limit_ms, reconnect_ms);
    TEST_ASSERT_TRUE_MESSAGE (old_app_ended,
                              "old draining application connection did not end after new RID "
                              "selection");
    TEST_ASSERT_FALSE_MESSAGE (saw_stale,
                               "stale record from ended pipe survived same-RID handover");
    TEST_ASSERT_TRUE_MESSAGE (saw_fresh, "fresh record from new pipe was not received");
}

void test_abnormal_completion_rst_closes_immediately ()
{
    router_pair_t *const p = setup_relayed_pair ("tcp", true, close_linger_ms, 0);
    p->relay->hold_application_from_sender ();

    const steady::time_point start = steady::now ();
    p->relay->reset_completion_with_rst ();
    while (!p->relay->snapshot ().receiver_app_ended_ever && elapsed_ms (start) < step_deadline_ms)
        msleep (1);
    const int took = elapsed_ms (start);
    const bool ended = p->relay->snapshot ().receiver_app_ended_ever;

    begin_sender_close_async (p);
    cleanup_relayed_pair ();

    TEST_ASSERT_TRUE (ended);
    TEST_ASSERT_LESS_THAN_INT (immediate_limit_ms, took);
}

void test_abnormal_completion_protocol_error_closes_immediately ()
{
    router_pair_t *const p = setup_relayed_pair ("tcp", true, close_linger_ms, 0);
    p->relay->hold_application_from_sender ();

    const steady::time_point start = steady::now ();
    p->relay->corrupt_completion_and_flush ();
    while (!p->relay->snapshot ().receiver_app_ended_ever && elapsed_ms (start) < step_deadline_ms)
        msleep (1);
    const int took = elapsed_ms (start);
    const bool ended = p->relay->snapshot ().receiver_app_ended_ever;

    begin_sender_close_async (p);
    cleanup_relayed_pair ();

    TEST_ASSERT_TRUE (ended);
    TEST_ASSERT_LESS_THAN_INT (immediate_limit_ms, took);
}

void test_receiver_close_and_disconnect_skip_drain ()
{
    // zlink_close during drain
    {
        router_pair_t *const p = setup_relayed_pair ("tcp", true, close_linger_ms, 0);
        p->relay->hold_application_from_sender ();
        p->relay->forward_completion_fin_only ();
        const steady::time_point comp_wait = steady::now ();
        while (!p->relay->snapshot ().receiver_comp_ended
               && elapsed_ms (comp_wait) < step_deadline_ms)
            msleep (1);
        TEST_ASSERT_TRUE (p->relay->snapshot ().receiver_comp_ended);

        const steady::time_point close_start = steady::now ();
        close_receiver_sync (p);
        const int took = elapsed_ms (close_start);

        begin_sender_close_async (p);
        cleanup_relayed_pair ();

        TEST_ASSERT_LESS_THAN_INT (immediate_limit_ms, took);
    }

    // zlink_disconnect_rid during drain
    {
        router_pair_t *const p = setup_relayed_pair ("tcp", true, close_linger_ms, 0);
        p->relay->hold_application_from_sender ();
        p->relay->forward_completion_fin_only ();
        const steady::time_point comp_wait = steady::now ();
        while (!p->relay->snapshot ().receiver_comp_ended
               && elapsed_ms (comp_wait) < step_deadline_ms)
            msleep (1);
        TEST_ASSERT_TRUE (p->relay->snapshot ().receiver_comp_ended);

        const steady::time_point disc_start = steady::now ();
        TEST_ASSERT_SUCCESS_ERRNO (zlink_disconnect_rid (p->receiver, &p->sender_rid));
        while (!p->relay->snapshot ().receiver_app_ended_ever
               && elapsed_ms (disc_start) < step_deadline_ms)
            msleep (1);
        const int took = elapsed_ms (disc_start);
        const bool ended = p->relay->snapshot ().receiver_app_ended_ever;

        begin_sender_close_async (p);
        cleanup_relayed_pair ();

        TEST_ASSERT_TRUE (ended);
        TEST_ASSERT_LESS_THAN_INT (immediate_limit_ms, took);
    }
}

void test_relayed_eof_first_50x_dialer_sender ()
{
    run_relayed_repeat_case (true);
}

void test_relayed_eof_first_50x_listener_sender ()
{
    run_relayed_repeat_case (false);
}

void test_direct_tcp_close_linger_1000_dialer_sender ()
{
    run_direct_close_case ("tcp", true);
}

void test_direct_tcp_close_linger_1000_listener_sender ()
{
    run_direct_close_case ("tcp", false);
}

void test_direct_tls_close_linger_1000_dialer_sender ()
{
    run_direct_close_case ("tls", true);
}

void test_direct_tls_close_linger_1000_listener_sender ()
{
    run_direct_close_case ("tls", false);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_tcp_completion_eof_first_dialer_sender);
    RUN_TEST (test_tcp_completion_eof_first_listener_sender);
    RUN_TEST (test_tls_completion_eof_first_dialer_sender);
    RUN_TEST (test_tls_completion_eof_first_listener_sender);
    RUN_TEST (test_ws_completion_eof_first_dialer_sender);
    RUN_TEST (test_ws_completion_eof_first_listener_sender);
    RUN_TEST (test_wss_completion_eof_first_dialer_sender);
    RUN_TEST (test_wss_completion_eof_first_listener_sender);
    RUN_TEST (test_late_pull_after_one_second_preserves_messages);
    RUN_TEST (test_linger_zero_does_not_wait);
    RUN_TEST (test_pending_output_stops_input_after_one_second_expiry);
    RUN_TEST (test_missing_application_eof_expires_within_one_second_listener);
    RUN_TEST (test_missing_application_eof_expires_within_one_second_dialer);
    RUN_TEST (test_dialer_reconnect_defers_and_preserves_linger_after_drain_expiry);
    RUN_TEST (test_same_rid_reconnect_discards_stale_records);
    RUN_TEST (test_abnormal_completion_rst_closes_immediately);
    RUN_TEST (test_abnormal_completion_protocol_error_closes_immediately);
    RUN_TEST (test_receiver_close_and_disconnect_skip_drain);
    RUN_TEST (test_relayed_eof_first_50x_dialer_sender);
    RUN_TEST (test_relayed_eof_first_50x_listener_sender);
    RUN_TEST (test_direct_tcp_close_linger_1000_dialer_sender);
    RUN_TEST (test_direct_tcp_close_linger_1000_listener_sender);
    RUN_TEST (test_direct_tls_close_linger_1000_dialer_sender);
    RUN_TEST (test_direct_tls_close_linger_1000_listener_sender);
    return UNITY_END ();
}
