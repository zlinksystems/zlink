/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include <zlink_enum.h>

namespace zlink::detail
{

enum class context_option_id : int
{
    io_threads = 1,
    max_sockets = 2,
    socket_limit = 3,
    thread_priority = 22,
    thread_sched_policy = 4,
    msg_t_size = 6,
    thread_affinity_cpu_add = 7,
    thread_affinity_cpu_remove = 8,
    thread_name_prefix = 9,
    blocky = 10,
    auto_hwm_enable = 12,
    auto_hwm_recalc_debounce_ms = 14,
    auto_hwm_profile = 17,
    core_hwm_memory_limit_bytes = 19,
    core_hwm_budget_bytes = 21
};

enum class socket_option_id : int
{
    sndbuf = 12293,
    rcvbuf = 12294,
    linger = 12298,
    reconnect_ivl = 12299,
    backlog = 12300,
    reconnect_ivl_max = 12301,
    maxmsgsize = 12302,
    sndhwm = 12303,
    rcvhwm = 12304,
    rcvtimeo = 12306,
    sndtimeo = 12307,
    last_endpoint = 12308,
    tcp_keepalive = 12309,
    tcp_keepalive_cnt = ZLINK_OPT_TCP_KEEPALIVE_CNT,
    tcp_keepalive_idle = ZLINK_OPT_TCP_KEEPALIVE_IDLE,
    tcp_keepalive_intvl = ZLINK_OPT_TCP_KEEPALIVE_INTVL,
    tcp_nodelay = 12337,
    immediate = 12313,
    ipv6 = 12314,
    submit_retry_mode = 12343,
    submit_retry_timeout = 12344,
    submit_retry_attempts = 12345,
    connect_timeout = 12324,
    tcp_maxrt = ZLINK_OPT_TCP_MAXRT,
    rid_duplicate_policy = 12339
};

enum class router_option_id : int
{
    mandatory = 12545,
    probe = 12547,
    connect_routing_id = 12548,
    request_timeout_ms = 12549,
    weight = 12550
};

enum class dealer_option_id : int
{
    probe = 12801,
    request_timeout_ms = 12802,
    weight = 12803
};

enum class pub_option_id : int
{
    verbose = 13057,
    verboser = 13058,
    manual = 13059,
    manual_last_value = 13060,
    nodrop = 13061,
    welcome_msg = 13062,
    topics_count = 13063,
    approve_subscribe = 13064,
    reject_subscribe = 13065
};

enum class sub_option_id : int
{
    topics_count = 13312
};

enum class stream_option_id : int
{
    notify = ZLINK_STREAM_OPT_NOTIFY,
    recv_mode = ZLINK_STREAM_OPT_RECV_MODE
};

} // namespace zlink::detail
