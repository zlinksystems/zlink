/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include <string.h>
#include <limits.h>

#include "core/options.hpp"
#include "utils/err.hpp"
#include "utils/macros.hpp"

#ifdef ZLINK_HAVE_UDP
#include "issuer/secure_zero.h"
#endif

zlink::options_t::stream_udp_options_t::~stream_udp_options_t ()
{
#ifdef ZLINK_HAVE_UDP
    zlink_udp_secure_zero (private_key, sizeof private_key);
    zlink_udp_secure_zero (previous_private_key, sizeof previous_private_key);
#endif
}

static int sockopt_invalid ()
{
#if defined(ZLINK_ACT_MILITANT)
    zlink_assert (false);
#endif
    errno = EINVAL;
    return -1;
}

int zlink::do_getsockopt (void *const optval_, size_t *const optvallen_, const std::string &value_)
{
    return do_getsockopt (optval_, optvallen_, value_.c_str (), value_.size () + 1);
}

int zlink::do_getsockopt (void *const optval_,
                          size_t *const optvallen_,
                          const void *value_,
                          const size_t value_len_)
{
    if (*optvallen_ < value_len_) {
        *optvallen_ = value_len_;
        return sockopt_invalid ();
    }
    memcpy (optval_, value_, value_len_);
    memset (static_cast<char *> (optval_) + value_len_, 0, *optvallen_ - value_len_);
    *optvallen_ = value_len_;
    return 0;
}

template <typename T>
static int do_setsockopt (const void *const optval_, const size_t optvallen_, T *const out_value_)
{
    if (optvallen_ == sizeof (T)) {
        memcpy (out_value_, optval_, sizeof (T));
        return 0;
    }
    return sockopt_invalid ();
}

int zlink::do_setsockopt_int_as_bool_strict (const void *const optval_,
                                             const size_t optvallen_,
                                             bool *const out_value_)
{
    int value = -1;
    if (do_setsockopt (optval_, optvallen_, &value) == -1)
        return -1;
    if (value == 0 || value == 1) {
        *out_value_ = (value != 0);
        return 0;
    }
    return sockopt_invalid ();
}

int zlink::do_setsockopt_int_as_bool_relaxed (const void *const optval_,
                                              const size_t optvallen_,
                                              bool *const out_value_)
{
    int value = -1;
    if (do_setsockopt (optval_, optvallen_, &value) == -1)
        return -1;
    *out_value_ = (value != 0);
    return 0;
}


const uint64_t default_hwm_bytes = ZLINK_HWM_BYTES_DFLT;
const int default_read_batch_size = 8 * 1024;
// A write carries only bytes that are already ready. A larger cap means fewer
// kernel sends per message when many records are queued.
const int default_write_batch_size = 16 * 1024;

zlink::options_t::options_t () :
    sndhwm (default_hwm_bytes),
    rcvhwm (default_hwm_bytes),
    affinity (0),
    routing_id_size (0),
    rate (100),
    recovery_ivl (10000),
    multicast_hops (1),
    multicast_maxtpdu (1500),
    sndbuf (-1),
    rcvbuf (-1),
    tos (0),
    type (-1),
    linger (-1),
    connect_timeout (0),
    tcp_maxrt (0),
    reconnect_ivl (100),
    reconnect_ivl_max (0),
    backlog (100),
    maxmsgsize (-1),
    rcvtimeo (1000),
    sndtimeo (1000),
    submit_retry_mode (ZLINK_SUBMIT_RETRY_OFF),
    submit_retry_timeout (0),
    submit_retry_attempts (0),
    send_pending_max_msgs (0),
    send_pending_max_bytes (0),
    ipv6 (false),
    immediate (0),
    filter (false),
    invert_matching (false),
    recv_routing_id (false),
    stream_notify (false),
    stream_recv_mode (ZLINK_STREAM_RECV_MODE_UNSPECIFIED),
    tcp_keepalive (-1),
    tcp_keepalive_cnt (-1),
    tcp_keepalive_idle (-1),
    tcp_keepalive_intvl (-1),
    tcp_nodelay (1),
    zmp_metadata (false),
    transport_lane (transport_lane_application),
    transport_lane_count (0),
    physical_queue_class (physical_queue_class_application),
    transport_pair_id (0),
    transport_pair_generation (0),
    transport_pair_initiator (false),
    transport_pair_state (),
    socket_id (0),
    conflate (false),
    handshake_ivl (30000),
    connected (false),
    in_batch_size (default_read_batch_size),
    out_batch_size (default_write_batch_size),
    zero_copy (true),
    monitor_event_version (1),
    can_send_hello_msg (false),
    can_recv_disconnect_msg (false),
    can_recv_hiccup_msg (false),
    busy_poll (0),
    rid_duplicate_policy (ZLINK_RID_DUPLICATE_REJECT),
    peer_weight (100)
#ifdef ZLINK_HAVE_TLS
    ,
    tls_verify (1),
    tls_require_client_cert (0),
    tls_trust_system (1)
#endif
{
}
