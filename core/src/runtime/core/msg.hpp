/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_MSG_HPP_INCLUDE__
#define __ZLINK_MSG_HPP_INCLUDE__

#include <stddef.h>
#include <stdio.h>
#include <stdint.h>
#include <cerrno>
#include <cstring>
#include <type_traits>
#include <vector>

#include "utils/config.hpp"
#include "utils/err.hpp"
#include "utils/likely.hpp"
#include "utils/fd.hpp"
#include "utils/atomic_counter.hpp"
//  Group functionality (originally from draft API)
#define ZLINK_GROUP_MAX_LENGTH 255

//  bits 2-5
#define CMD_TYPE_MASK 0x1c

//  msg_t::size ()/data () are executed ~21 and ~7 times per application
//  message on the router fast path. Left to its own judgement the compiler
//  keeps emitting out-of-line copies (17 Ir per call, of which call/ret and
//  the register shuffle are the majority), so the attribute is applied where
//  the profile says it pays.
#if defined __GNUC__ || defined __clang__
#define ZLINK_MSG_INLINE inline __attribute__ ((always_inline))
#else
#define ZLINK_MSG_INLINE inline
#endif

//  Signature for free function to deallocate the message content.
//  Note that it has to be declared as "C" so that it is the same as
//  zlink_free_fn defined in zlink.h.
extern "C" {
typedef void (msg_free_fn) (void *data_, void *hint_);
}

namespace zlink
{
//  Note that this structure needs to be explicitly constructed
//  (init functions) and destructed (close function).

static const char cancel_cmd_name[] = "\6CANCEL";
static const char sub_cmd_name[] = "\x9SUBSCRIBE";

class msg_t
{
  public:
    //  Shared message buffer. Message data are either allocated in one
    //  continuous block along with this structure - thus avoiding one
    //  malloc/free pair or they are stored in user-supplied memory.
    //  In the latter case, ffn member stores pointer to the function to be
    //  used to deallocate the data. If the buffer is actually shared (there
    //  are at least 2 references to it) refcount member contains number of
    //  references.
    struct content_t
    {
        void *data;
        size_t size;
        msg_free_fn *ffn;
        void *hint;
        zlink::atomic_counter_t refcnt;
    };

    //  Message flags.
    enum
    {
        more = 1,    //  Followed by more parts
        command = 2, //  Command frame (see ZMP spec)
        //  Command types, use only bits 2-5 and compare with ==, not bitwise,
        //  a command can never be of more that one type at the same time
        ping = 4,
        pong = 8,
        subscribe = 12,
        cancel = 16,
        close_cmd = 20,
        credential = 32,
        routing_id = 64,
        shared = 128
    };

    ZLINK_MSG_INLINE bool check () const
    {
        return std::memcmp (_u.base.validity_signature, _validity_signature,
                            validity_signature_size) == 0
               && _u.base.type >= type_min && _u.base.type <= type_max;
    }

    //  Empty message. Kept inline: it is the single most frequently executed
    //  msg_t entry point (~33 calls per application message on the router
    //  fast path) and its body is a handful of stores. No invalidate() first:
    //  every field the signature guards is overwritten before mark_valid ()
    //  publishes it again, so zeroing the signature only to rewrite it is
    //  pure work.
    int init ()
    {
        _u.vsm.flags = 0;
        _u.vsm.size = 0;
        _u.vsm.routing_id = 0;
        _u.vsm.transport_connection_id = 0;
        _u.base.auxiliary.bytes[0] = auxiliary_none;
        std::memcpy (_u.base.validity_signature, _validity_signature,
                     validity_signature_size);
        _u.base.type = static_cast<unsigned char> (type_vsm);
        return 0;
    }

    int
    init (void *data_, size_t size_, msg_free_fn *ffn_, void *hint_, content_t *content_ = NULL);

    int init_size (size_t size_);
    int init_buffer (const void *buf_, size_t size_);
    int init_data (void *data_, size_t size_, msg_free_fn *ffn_, void *hint_);
    // Create a message view for [offset_, offset_ + size_) from src_.
    // Large-message sources share underlying storage; small sources fall back to
    // a copy.
    int init_view (msg_t &src_, size_t offset_, size_t size_);
    int init_external_storage (
      content_t *content_, void *data_, size_t size_, msg_free_fn *ffn_, void *hint_);
    int init_delimiter ();
    int init_subscribe (const size_t size_, const unsigned char *topic);
    int init_cancel (const size_t size_, const unsigned char *topic);
    ZLINK_MSG_INLINE int close ()
    {
        //  Check the validity of the message.
        if (unlikely (!check ())) {
            errno = EFAULT;
            return -1;
        }
        const unsigned char type = _u.base.type;
        if (type == type_lmsg || type == type_zclmsg
            || _u.base.auxiliary.bytes[0] == auxiliary_group_long)
            return close_slow ();
        _u.base.auxiliary.bytes[0] = auxiliary_none;
        std::memset (_u.base.validity_signature, 0,
                     sizeof (_u.base.validity_signature));
        _u.base.type = 0;
        return 0;
    }
    int move (msg_t &src_);
    int copy (msg_t &src_);
    int init_copy (msg_t &src_)
    {
        if (init () != 0)
            return -1;
        if (copy (src_) != 0) {
            const int saved_errno = errno;
            const int close_rc = close ();
            errno_assert (close_rc == 0);
            errno = saved_errno;
            return -1;
        }
        return 0;
    }

    //  data () and size () are on every send/recv path (7-21 calls per
    //  application message). The abort reporting lives out of line in
    //  report_invalid () so that the hot body stays small enough to inline;
    //  the check itself, and the abort it triggers, are unchanged.
    ZLINK_MSG_INLINE void *data ()
    {
        if (unlikely (!check ()))
            report_invalid ("msg_t::data: check ()");
        switch (_u.base.type) {
            case type_vsm:
                return _u.vsm.data;
            case type_lmsg:
                return _u.lmsg.content->data;
            case type_cmsg:
                return _u.cmsg.data;
            case type_zclmsg:
                return _u.zclmsg.content->data;
            default:
                report_invalid ("msg_t::data: type");
        }
    }

    ZLINK_MSG_INLINE size_t size () const
    {
        if (unlikely (!check ()))
            report_invalid ("msg_t::size: check ()");
        switch (_u.base.type) {
            case type_vsm:
                return _u.vsm.size;
            case type_lmsg:
                return _u.lmsg.content->size;
            case type_zclmsg:
                return _u.zclmsg.content->size;
            case type_cmsg:
                return _u.cmsg.size;
            default:
                report_invalid ("msg_t::size: type");
        }
    }

    uint32_t refcnt_value () const;
    unsigned char flags () const;
    void set_flags (unsigned char flags_);
    void reset_flags (unsigned char flags_);
    bool is_routing_id () const;
    bool is_credential () const;
    bool is_delimiter () const;
    bool is_ping () const;
    bool is_pong () const;
    bool is_close_cmd () const;

    //  These are called on each message received by the session_base class,
    //  so get them inlined to avoid the overhead of 2 function calls per msg
    bool is_subscribe () const { return (_u.base.flags & CMD_TYPE_MASK) == subscribe; }

    bool is_cancel () const { return (_u.base.flags & CMD_TYPE_MASK) == cancel; }

    size_t command_body_size () const;
    void *command_body ();
    bool is_vsm () const;
    bool is_cmsg () const;
    bool is_lmsg () const;
    bool is_zcmsg () const;
    uint32_t get_routing_id () const;
    int set_routing_id (uint32_t routing_id_);
    int reset_routing_id ();
    uint64_t transport_connection_id () const;
    void set_transport_connection_id (uint64_t connection_id_);
    const char *group () const;
    int set_group (const char *group_);
    int set_group (const char *, size_t length_);
    bool has_long_group () const;

    int set_request_reply_metadata (unsigned char kind_, uint64_t sequence_);
    bool get_request_reply_metadata (unsigned char *kind_out_,
                                     uint64_t *sequence_out_) const;
    void reset_request_reply_metadata ();
    void set_stream_udp_message_info (const zlink_stream_udp_message_info_t &info_);
    zlink_stream_udp_message_info_t stream_udp_message_info () const;

    //  After calling this function you can copy the message in POD-style
    //  refs_ times. No need to call copy.
    void add_refs (int refs_);

    //  Removes references previously added by add_refs. If the number of
    //  references drops to 0, the message is closed and false is returned.
    bool rm_refs (int refs_);

    //  Size in bytes of the largest message that is still copied around
    //  rather than being reference-counted.
    enum
    {
        msg_t_size = 64,
        auxiliary_size = 16
    };
    enum
    {
        validity_signature_size = 4,
        max_vsm_size = msg_t_size
                       - (3 + validity_signature_size + auxiliary_size
                          + sizeof (uint32_t) + sizeof (uint64_t))
    };
    enum
    {
        ping_cmd_name_size = 5,   // 4PING
        cancel_cmd_name_size = 7, // 6CANCEL
        sub_cmd_name_size = 10    // 9SUBSCRIBE
    };

  private:
    static constexpr unsigned char _validity_signature[validity_signature_size] = {
      0x5a, 0x4c, 0x4d, 0x47};

    [[noreturn]] static void report_invalid (const char *what_);

    static bool
    release_content (content_t *content_, bool lmsg_owner_, int refs_, bool shared_ = true);
    static void call_dec_ref_on_slice (void *data_, void *hint_);
    zlink::atomic_counter_t *refcnt ();

    //  Different message types.
    enum type_t
    {
        type_min = 101,
        //  VSM messages store the content in the message itself
        type_vsm = 101,
        //  LMSG messages store the content in malloc-ed memory
        type_lmsg = 102,
        //  Delimiter messages are used in envelopes
        type_delimiter = 103,
        //  CMSG messages point to constant data
        type_cmsg = 104,

        // zero-copy LMSG message for v2_decoder
        type_zclmsg = 105,

        type_max = 105
    };

    void mark_valid (type_t type_);
    void invalidate ();
    void initialize_auxiliary ();
    void clear_auxiliary ();
    int close_slow ();

    enum auxiliary_type_t : unsigned char
    {
        auxiliary_none,
        auxiliary_group_short,
        auxiliary_group_long,
        auxiliary_request_reply,
        auxiliary_stream_udp
    };

    struct long_group_t
    {
        char group[ZLINK_GROUP_MAX_LENGTH + 1];
        atomic_counter_t refcnt;
    };

    union message_auxiliary_t
    {
        unsigned char bytes[auxiliary_size];
        struct
        {
            unsigned char type;
            char group[15];
        } group_short;
        struct
        {
            unsigned char type;
            long_group_t *content;
        } group_long;
        struct
        {
            unsigned char type;
            unsigned char kind;
            unsigned char reserved[6];
            uint64_t sequence;
        } request_reply;
        struct
        {
            unsigned char type;
            zlink_stream_udp_message_info_t info;
        } stream_udp;
    };

    static_assert (sizeof (message_auxiliary_t) == auxiliary_size,
                   "msg_t auxiliary storage must remain 16 bytes");
    static_assert (std::is_trivially_copyable<message_auxiliary_t>::value,
                   "msg_t auxiliary storage must support raw relocation");
    static_assert (offsetof (message_auxiliary_t, request_reply.sequence) == 8,
                   "request-reply sequence must start at auxiliary byte 8");

    //  Note that fields shared between different message types are not
    //  moved to the parent class (msg_t). This way we get tighter packing
    //  of the data. Shared fields can be accessed via 'base' member of
    //  the union.
    union
    {
        struct
        {
            unsigned char unused[msg_t_size
                                 - (validity_signature_size + 2
                                    + sizeof (uint32_t) + sizeof (uint64_t)
                                    + sizeof (message_auxiliary_t))];
            unsigned char validity_signature[validity_signature_size];
            unsigned char type;
            unsigned char flags;
            uint32_t routing_id;
            uint64_t transport_connection_id;
            message_auxiliary_t auxiliary;
        } base;
        struct
        {
            unsigned char data[max_vsm_size];
            unsigned char size;
            unsigned char validity_signature[validity_signature_size];
            unsigned char type;
            unsigned char flags;
            uint32_t routing_id;
            uint64_t transport_connection_id;
            message_auxiliary_t auxiliary;
        } vsm;
        struct
        {
            content_t *content;
            unsigned char
              unused[msg_t_size
                     - (sizeof (content_t *) + validity_signature_size + 2
                        + sizeof (uint32_t)
                        + sizeof (uint64_t) + sizeof (message_auxiliary_t))];
            unsigned char validity_signature[validity_signature_size];
            unsigned char type;
            unsigned char flags;
            uint32_t routing_id;
            uint64_t transport_connection_id;
            message_auxiliary_t auxiliary;
        } lmsg;
        struct
        {
            content_t *content;
            unsigned char
              unused[msg_t_size
                     - (sizeof (content_t *) + validity_signature_size + 2
                        + sizeof (uint32_t)
                        + sizeof (uint64_t) + sizeof (message_auxiliary_t))];
            unsigned char validity_signature[validity_signature_size];
            unsigned char type;
            unsigned char flags;
            uint32_t routing_id;
            uint64_t transport_connection_id;
            message_auxiliary_t auxiliary;
        } zclmsg;
        struct
        {
            void *data;
            size_t size;
            unsigned char unused[msg_t_size
                                 - (sizeof (void *) + sizeof (size_t)
                                    + validity_signature_size + 2
                                    + sizeof (uint32_t) + sizeof (uint64_t)
                                    + sizeof (message_auxiliary_t))];
            unsigned char validity_signature[validity_signature_size];
            unsigned char type;
            unsigned char flags;
            uint32_t routing_id;
            uint64_t transport_connection_id;
            message_auxiliary_t auxiliary;
        } cmsg;
        struct
        {
            unsigned char unused[msg_t_size
                                 - (validity_signature_size + 2
                                    + sizeof (uint32_t) + sizeof (uint64_t)
                                    + sizeof (message_auxiliary_t))];
            unsigned char validity_signature[validity_signature_size];
            unsigned char type;
            unsigned char flags;
            uint32_t routing_id;
            uint64_t transport_connection_id;
            message_auxiliary_t auxiliary;
        } delimiter;
    } _u;
};

static_assert (sizeof (msg_t) == msg_t::msg_t_size,
               "msg_t public representation must remain 64 bytes");
static_assert (msg_t::max_vsm_size == 29,
               "msg_t inline payload capacity must remain 29 bytes");
static_assert (std::is_trivially_copyable<msg_t>::value,
               "msg_t must support existing raw relocation paths");

inline int close_and_return (zlink::msg_t *msg_, int echo_)
{
    // Since we abort on close failure we preserve errno for success case.
    const int err = errno;
    const int rc = msg_->close ();
    errno_assert (rc == 0);
    errno = err;
    return echo_;
}

inline int close_and_return (zlink::msg_t msg_[], int count_, int echo_)
{
    for (int i = 0; i < count_; i++)
        close_and_return (&msg_[i], 0);
    return echo_;
}
}

#endif
