/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_TEST_RECV_RECORD_PEER_FIXTURE_HPP
#define ZLINK_TEST_RECV_RECORD_PEER_FIXTURE_HPP

#include "contract_socket_pair_fixture.hpp"

#include "api/socket/request_reply_protocol_internal.hpp"
#include "api/socket/socket_request_reply_internal.hpp"
#include "core/msg.hpp"

#include <atomic>
#include <cstring>
#include <string>
#include <vector>

inline void init_text_part (zlink_msg_t *part_, const std::string &text_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (part_, text_.size ()));
    memcpy (zlink_msg_data (part_), text_.data (), text_.size ());
}

// A ROUTER or DEALER receiver and its peer, driven through the same calls, so
// one test body covers both public whole-record receive functions.
class recv_record_peer_t
{
  public:
    explicit recv_record_peer_t (int receiver_type_) :
        _router (test_context_socket (ZLINK_SOCKET_ROUTER)),
        _dealer (test_context_socket (ZLINK_SOCKET_DEALER)),
        _router_receives (receiver_type_ == ZLINK_CORE_SOCKET_ROUTER),
        _pair (_router, _dealer),
        _untouched_rid (),
        _source_rid (&_untouched_rid),
        _reply_token (untouched_token)
    {
    }

    ~recv_record_peer_t ()
    {
        test_context_socket_close_zero_linger (_dealer);
        test_context_socket_close_zero_linger (_router);
    }

    void send (zlink_msg_t *parts_, size_t part_count_)
    {
        const zlink_submit_result_t rc =
          _router_receives
            ? zlink_send (_dealer, parts_, part_count_, ZLINK_SEND_FLAGS_NONE,
                          NULL, NULL)
            : zlink_send_rid (_router, &_pair.rids[1], parts_, part_count_,
                              ZLINK_SEND_FLAGS_NONE, NULL, NULL);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
        _pair.pump ();
    }

    void send_text_record (const char *prefix_, size_t part_count_)
    {
        std::vector<zlink_msg_t> parts (part_count_);
        for (size_t i = 0; i < part_count_; ++i) {
            init_text_part (&parts[i], part_text (prefix_, i));
        }
        send (&parts[0], part_count_);
    }

    zlink_recv_result_t receive (zlink_msg_t *parts_out_, size_t capacity_,
                                 size_t *part_count_out_,
                                 zlink_recv_flags_t flags_)
    {
        _source_rid = &_untouched_rid;
        _reply_token = untouched_token;
        return _router_receives
                 ? zlink_router_recv (_router, &_source_rid, &_reply_token,
                                      parts_out_, capacity_, part_count_out_,
                                      flags_)
                 : zlink_recv (_dealer, &_source_rid, parts_out_, capacity_,
                               part_count_out_, flags_);
    }

    void assert_metadata_outputs_untouched () const
    {
        TEST_ASSERT_EQUAL_PTR (&_untouched_rid, _source_rid);
        TEST_ASSERT_EQUAL_UINT64 (untouched_token, _reply_token);
    }

    void pump () { _pair.pump (); }
    zlink::socket_base_t *sender ()
    {
        return _pair.cores[_router_receives ? 1 : 0];
    }
    void *sender_handle () { return _router_receives ? _dealer : _router; }
    zlink::socket_base_t *receiver ()
    {
        return _pair.cores[_router_receives ? 0 : 1];
    }
    zlink::pipe_t *receiver_pipe ()
    {
        return _pair.application[_router_receives ? 0 : 1];
    }
    zlink::pipe_t *sender_pipe ()
    {
        return _pair.application[_router_receives ? 1 : 0];
    }

    static std::string part_text (const char *prefix_, size_t index_)
    {
        return std::string (prefix_) + "-" + std::to_string (index_);
    }

  private:
    enum
    {
        untouched_token = 0x5eed
    };

    void *const _router;
    void *const _dealer;
    const bool _router_receives;
    contract_socket_pair_t _pair;
    const zlink_routing_id_t _untouched_rid;
    const zlink_routing_id_t *_source_rid;
    zlink_reply_token_t _reply_token;
};

inline void assert_text_record (zlink_msg_t *parts_, size_t part_count_,
                                const char *prefix_, size_t expected_count_)
{
    TEST_ASSERT_EQUAL_UINT64 (expected_count_, part_count_);
    for (size_t i = 0; i < part_count_; ++i) {
        const std::string text = recv_record_peer_t::part_text (prefix_, i);
        TEST_ASSERT_EQUAL_UINT64 (text.size (), zlink_msg_size (&parts_[i]));
        TEST_ASSERT_EQUAL_MEMORY (text.data (), zlink_msg_data (&parts_[i]),
                                  text.size ());
    }
}

#endif
