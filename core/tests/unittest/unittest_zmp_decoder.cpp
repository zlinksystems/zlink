/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil.hpp"

#include "utils/ip.hpp"
#include "core/msg.hpp"
#include "protocol/decoder_allocators.hpp"
#include "protocol/wire.hpp"
#include "protocol/zmp_decoder.hpp"
#include "protocol/zmp_control.hpp"
#include "protocol/zmp_metadata.hpp"
#include "protocol/zmp_protocol.hpp"

#include <algorithm>
#include <atomic>
#include <limits>
#include <thread>
#include <unity.h>
#include <utility>
#include <vector>

void setUp ()
{
}

void tearDown ()
{
}

void test_unlimited_application_record_charge_limit_uses_wire_payload_max ()
{
    TEST_ASSERT_EQUAL_UINT64 (
      UINT64_C (4296015871),
      zlink::zmp_application_record_charge_limit (zlink::zmp_max_body_size));
    TEST_ASSERT_EQUAL_UINT64 (
      UINT64_MAX, zlink::zmp_application_record_charge_limit (UINT64_MAX));
}

static void build_header (unsigned char *buf_, unsigned char flags_,
                          uint32_t body_len_,
                          unsigned char kind_ = zlink::zmp_kind_data)
{
    buf_[0] = zlink::zmp_magic;
    buf_[1] = zlink::zmp_version;
    buf_[2] = flags_;
    buf_[3] = kind_;
    zlink::put_uint32 (buf_ + 4, body_len_);
}

static void build_request_reply_header (unsigned char *buf_,
                                        unsigned char flags_,
                                        unsigned char kind_,
                                        uint32_t body_len_,
                                        uint64_t sequence_)
{
    build_header (buf_, flags_, body_len_, kind_);
    zlink::put_uint64 (buf_ + zlink::zmp_header_size, sequence_);
}

static void init_allocator_backed_message (
  zlink::shared_message_memory_allocator &allocator_, unsigned char *data_,
  zlink::msg_t *msg_)
{
    const int rc = msg_->init (
      data_, zlink::msg_t::max_vsm_size,
      &zlink::shared_message_memory_allocator::call_dec_ref,
      allocator_.buffer (), allocator_.provide_content ());
    TEST_ASSERT_EQUAL_INT (0, rc);
    TEST_ASSERT_TRUE (msg_->is_zcmsg ());
    allocator_.advance_content ();
    allocator_.inc_ref ();
}

struct fake_frame_admission_t
{
    fake_frame_admission_t () :
        allow (false), reject_errno (EAGAIN), calls (0), releases (0),
        payload_bytes (0), flags (0)
    {
    }

    static int reserve (void *subject_, uint32_t payload_bytes_,
                        unsigned char flags_, void **reservation_out_)
    {
        fake_frame_admission_t *self =
          static_cast<fake_frame_admission_t *> (subject_);
        ++self->calls;
        self->payload_bytes = payload_bytes_;
        self->flags = flags_;
        *reservation_out_ = NULL;
        if (!self->allow) {
            errno = self->reject_errno;
            return -1;
        }
        *reservation_out_ = self;
        return 0;
    }

    static void release (void *subject_, void *reservation_)
    {
        fake_frame_admission_t *self =
          static_cast<fake_frame_admission_t *> (subject_);
        TEST_ASSERT_EQUAL_PTR (self, reservation_);
        ++self->releases;
    }

    bool allow;
    int reject_errno;
    int calls;
    int releases;
    uint32_t payload_bytes;
    unsigned char flags;
};

void test_invalid_magic ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    unsigned char buf[zlink::zmp_header_size];
    build_header (buf, 0, 0);
    buf[0] = 0x00;
    size_t processed = 0;
    const int rc = decoder.decode (buf, sizeof (buf), processed);
    TEST_ASSERT_EQUAL_INT (-1, rc);
    TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_invalid_magic, decoder.error_code ());
}

void test_version_mismatch ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    unsigned char buf[zlink::zmp_header_size];
    build_header (buf, 0, 0);
    buf[1] = static_cast<unsigned char> (zlink::zmp_version + 1);
    size_t processed = 0;
    const int rc = decoder.decode (buf, sizeof (buf), processed);
    TEST_ASSERT_EQUAL_INT (-1, rc);
    TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_version_mismatch, decoder.error_code ());
}

void test_flags_invalid ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    unsigned char buf[zlink::zmp_header_size];
    build_header (buf, zlink::zmp_flag_control | zlink::zmp_flag_more, 0);
    size_t processed = 0;
    const int rc = decoder.decode (buf, sizeof (buf), processed);
    TEST_ASSERT_EQUAL_INT (-1, rc);
    TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_flags_invalid, decoder.error_code ());
}

void test_subscribe_cancel_invalid ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    unsigned char buf[zlink::zmp_header_size];
    build_header (buf, zlink::zmp_flag_subscribe | zlink::zmp_flag_cancel, 0);
    size_t processed = 0;
    const int rc = decoder.decode (buf, sizeof (buf), processed);
    TEST_ASSERT_EQUAL_INT (-1, rc);
    TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_flags_invalid, decoder.error_code ());
}

void test_body_too_large ()
{
    zlink::zmp_decoder_t decoder (64, 16);
    unsigned char buf[zlink::zmp_header_size];
    build_header (buf, 0, 32);
    size_t processed = 0;
    const int rc = decoder.decode (buf, sizeof (buf), processed);
    TEST_ASSERT_EQUAL_INT (-1, rc);
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_body_too_large, decoder.error_code ());
}

void test_zero_max_message_size_uses_unlimited_sentinel ()
{
    zlink::zmp_decoder_t decoder (64, 0);
    unsigned char frame[zlink::zmp_header_size + 4];
    build_header (frame, 0, 4);
    memcpy (frame + zlink::zmp_header_size, "body", 4);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_UINT64 (sizeof (frame), processed);
}

void test_multipart_aggregate_body_too_large_before_next_allocation ()
{
    zlink::zmp_decoder_t decoder (64, 10);
    unsigned char first[zlink::zmp_header_size + 6];
    build_header (first, zlink::zmp_flag_more, 6);
    memcpy (first + zlink::zmp_header_size, "first!", 6);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (first, sizeof (first), processed));

    unsigned char second[zlink::zmp_header_size];
    build_header (second, zlink::zmp_flag_more, 6);
    processed = 0;
    TEST_ASSERT_EQUAL_INT (
      -1, decoder.decode (second, sizeof (second), processed));
    TEST_ASSERT_EQUAL_UINT64 (sizeof (second), processed);
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_body_too_large,
                             decoder.error_code ());
}

void test_multipart_final_resets_aggregate_body_size ()
{
    zlink::zmp_decoder_t decoder (64, 10);
    unsigned char first[zlink::zmp_header_size + 6];
    build_header (first, zlink::zmp_flag_more, 6);
    memcpy (first + zlink::zmp_header_size, "first!", 6);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (first, sizeof (first), processed));

    unsigned char final[zlink::zmp_header_size + 4];
    build_header (final, 0, 4);
    memcpy (final + zlink::zmp_header_size, "done", 4);
    processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (final, sizeof (final), processed));

    unsigned char next[zlink::zmp_header_size + 10];
    build_header (next, 0, 10);
    memset (next + zlink::zmp_header_size, 'n', 10);
    processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (next, sizeof (next), processed));
}

void test_unknown_kind_is_rejected_before_admission ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    fake_frame_admission_t admission;
    decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve,
                                         NULL, &admission);

    unsigned char frame[zlink::zmp_header_size];
    build_header (frame, 0, 0, 0x7f);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (-1, decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_kind_invalid,
                             decoder.error_code ());
    TEST_ASSERT_EQUAL_INT (0, admission.calls);
}

void test_request_sequence_extension_can_be_fragmented ()
{
    unsigned char frame[zlink::zmp_request_reply_header_size + 4];
    const uint64_t sequence = UINT64_C (0x0102030405060708);
    build_request_reply_header (frame, 0, zlink::zmp_kind_request, 4,
                                sequence);
    memcpy (frame + zlink::zmp_request_reply_header_size, "body", 4);

    for (size_t extension_prefix = 1;
         extension_prefix < zlink::zmp_request_sequence_size;
         ++extension_prefix) {
        zlink::zmp_decoder_t decoder (64, -1);
        size_t processed = 0;
        TEST_ASSERT_EQUAL_INT (
          0, decoder.decode (frame, zlink::zmp_header_size, processed));
        TEST_ASSERT_EQUAL_UINT64 (zlink::zmp_header_size, processed);

        processed = 0;
        TEST_ASSERT_EQUAL_INT (
          0, decoder.decode (frame + zlink::zmp_header_size,
                             extension_prefix, processed));
        TEST_ASSERT_EQUAL_UINT64 (extension_prefix, processed);

        processed = 0;
        const size_t tail_size =
          zlink::zmp_request_sequence_size - extension_prefix + 4;
        TEST_ASSERT_EQUAL_INT (
          1, decoder.decode (
               frame + zlink::zmp_header_size + extension_prefix,
               tail_size, processed));
        TEST_ASSERT_EQUAL_UINT64 (tail_size, processed);
        TEST_ASSERT_EQUAL_UINT64 (4, decoder.msg ()->size ());
        TEST_ASSERT_EQUAL_MEMORY ("body", decoder.msg ()->data (), 4);

        unsigned char kind = 0;
        uint64_t decoded_sequence = 0;
        TEST_ASSERT_TRUE (decoder.msg ()->get_request_reply_metadata (
          &kind, &decoded_sequence));
        TEST_ASSERT_EQUAL_HEX8 (zlink::zmp_kind_request, kind);
        TEST_ASSERT_EQUAL_UINT64 (sequence, decoded_sequence);
    }

    zlink::zmp_decoder_t contiguous_decoder (64, -1);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, contiguous_decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_UINT64 (sizeof (frame), processed);
}

void test_zero_request_sequence_is_rejected_before_admission ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    fake_frame_admission_t admission;
    decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve,
                                         NULL, &admission);

    unsigned char frame[zlink::zmp_request_reply_header_size];
    build_request_reply_header (frame, 0, zlink::zmp_kind_reply, 0, 0);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (-1, decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_sequence_invalid,
                             decoder.error_code ());
    TEST_ASSERT_EQUAL_INT (0, admission.calls);
}

void test_request_reply_kind_rejects_special_flags ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    unsigned char frame[zlink::zmp_request_reply_header_size];
    build_request_reply_header (frame, zlink::zmp_flag_identity,
                                zlink::zmp_kind_request, 0, 1);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (-1, decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_flags_invalid,
                             decoder.error_code ());
}

void test_request_reply_kind_is_rejected_mid_multipart ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    unsigned char first[zlink::zmp_header_size];
    build_header (first, zlink::zmp_flag_more, 0);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (first, sizeof (first), processed));

    unsigned char second[zlink::zmp_request_reply_header_size];
    build_request_reply_header (second, 0, zlink::zmp_kind_request, 0, 9);
    processed = 0;
    TEST_ASSERT_EQUAL_INT (-1,
                           decoder.decode (second, sizeof (second), processed));
    TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_multipart_invalid,
                             decoder.error_code ());
}

void test_request_metadata_is_only_on_first_multipart_frame ()
{
    zlink::zmp_decoder_t decoder (64, -1);

    unsigned char first[zlink::zmp_request_reply_header_size];
    build_request_reply_header (first, zlink::zmp_flag_more,
                                zlink::zmp_kind_request, 0, 91);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (first, sizeof (first), processed));
    unsigned char kind = 0;
    uint64_t sequence = 0;
    TEST_ASSERT_TRUE (decoder.msg ()->get_request_reply_metadata (&kind,
                                                                  &sequence));
    TEST_ASSERT_EQUAL_HEX8 (zlink::zmp_kind_request, kind);
    TEST_ASSERT_EQUAL_UINT64 (91, sequence);

    unsigned char second[zlink::zmp_header_size];
    build_header (second, 0, 0);
    processed = 0;
    TEST_ASSERT_EQUAL_INT (1,
                           decoder.decode (second, sizeof (second), processed));
    TEST_ASSERT_FALSE (decoder.msg ()->get_request_reply_metadata (&kind,
                                                                   &sequence));
    TEST_ASSERT_EQUAL_HEX8 (0, kind);
    TEST_ASSERT_EQUAL_UINT64 (0, sequence);

    unsigned char next_request[zlink::zmp_request_reply_header_size];
    build_request_reply_header (next_request, 0, zlink::zmp_kind_request, 0,
                                92);
    processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (next_request, sizeof (next_request), processed));
}

void test_special_frame_is_rejected_mid_multipart ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    unsigned char first[zlink::zmp_header_size];
    build_header (first, zlink::zmp_flag_more, 0);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (first, sizeof (first), processed));

    unsigned char second[zlink::zmp_header_size];
    build_header (second, zlink::zmp_flag_identity, 0);
    processed = 0;
    TEST_ASSERT_EQUAL_INT (-1,
                           decoder.decode (second, sizeof (second), processed));
    TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_multipart_invalid,
                             decoder.error_code ());
}

void test_request_admission_retry_preserves_header_state ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    fake_frame_admission_t admission;
    decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve,
                                         NULL, &admission);

    unsigned char frame[zlink::zmp_request_reply_header_size + 4];
    build_request_reply_header (frame, zlink::zmp_flag_more,
                                zlink::zmp_kind_request, 4, 77);
    memcpy (frame + zlink::zmp_request_reply_header_size, "body", 4);

    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (-1, decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_UINT64 (zlink::zmp_request_reply_header_size, processed);
    TEST_ASSERT_EQUAL_UINT32 (4, admission.payload_bytes);
    TEST_ASSERT_TRUE (admission.flags & zlink::msg_t::more);

    admission.allow = true;
    TEST_ASSERT_EQUAL_INT (0, decoder.retry_frame_admission ());
    processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (frame + zlink::zmp_request_reply_header_size, 4,
                         processed));
    TEST_ASSERT_EQUAL_UINT64 (4, processed);

    unsigned char kind = 0;
    uint64_t sequence = 0;
    TEST_ASSERT_TRUE (decoder.msg ()->get_request_reply_metadata (&kind,
                                                                  &sequence));
    TEST_ASSERT_EQUAL_HEX8 (zlink::zmp_kind_request, kind);
    TEST_ASSERT_EQUAL_UINT64 (77, sequence);
}

void test_admission_retry_terminal_failure_clears_backpressure_state ()
{
    zlink::zmp_decoder_t decoder (64, 10);
    fake_frame_admission_t admission;
    decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve,
                                         NULL, &admission);

    unsigned char header[zlink::zmp_header_size];
    build_header (header, 0, 4);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (
      -1, decoder.decode (header, sizeof (header), processed));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_TRUE (decoder.allocation_backpressured ());

    admission.reject_errno = EMSGSIZE;
    TEST_ASSERT_EQUAL_INT (-1, decoder.retry_frame_admission ());
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, errno);
    TEST_ASSERT_FALSE (decoder.allocation_backpressured ());
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_body_too_large,
                             decoder.error_code ());
}

void test_stream_end_rejects_incomplete_base_extension_and_payload ()
{
    {
        zlink::zmp_decoder_t decoder (64, -1);
        unsigned char frame[zlink::zmp_header_size];
        build_header (frame, 0, 0);
        size_t processed = 0;
        TEST_ASSERT_EQUAL_INT (0, decoder.decode (frame, 3, processed));
        TEST_ASSERT_EQUAL_INT (-1, decoder.stream_end ());
        TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    }
    {
        zlink::zmp_decoder_t decoder (64, -1);
        unsigned char frame[zlink::zmp_request_reply_header_size];
        build_request_reply_header (frame, 0, zlink::zmp_kind_request, 0,
                                    1);
        size_t processed = 0;
        TEST_ASSERT_EQUAL_INT (
          0, decoder.decode (frame, zlink::zmp_header_size + 2, processed));
        TEST_ASSERT_EQUAL_INT (-1, decoder.stream_end ());
        TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    }
    {
        zlink::zmp_decoder_t decoder (64, -1);
        unsigned char frame[zlink::zmp_header_size + 4];
        build_header (frame, 0, 4);
        memcpy (frame + zlink::zmp_header_size, "bo", 2);
        size_t processed = 0;
        TEST_ASSERT_EQUAL_INT (
          0, decoder.decode (frame, zlink::zmp_header_size + 2, processed));
        TEST_ASSERT_EQUAL_INT (-1, decoder.stream_end ());
        TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    }
    {
        zlink::zmp_decoder_t decoder (64, -1);
        unsigned char frame[zlink::zmp_header_size];
        build_header (frame, zlink::zmp_flag_more, 0);
        size_t processed = 0;
        TEST_ASSERT_EQUAL_INT (1, decoder.decode (frame, sizeof (frame), processed));
        TEST_ASSERT_EQUAL_INT (-1, decoder.stream_end ());
        TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    }
}

void test_more_identity_allowed ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    unsigned char buf[zlink::zmp_header_size];
    build_header (buf, zlink::zmp_flag_more | zlink::zmp_flag_identity, 0);
    size_t processed = 0;
    const int rc = decoder.decode (buf, sizeof (buf), processed);
    TEST_ASSERT_EQUAL_INT (1, rc);
    const unsigned char flags = decoder.msg ()->flags ();
    TEST_ASSERT_TRUE (flags & zlink::msg_t::more);
    TEST_ASSERT_TRUE (flags & zlink::msg_t::routing_id);
}

void test_payload_admission_precedes_body_allocation_and_can_retry ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    fake_frame_admission_t admission;
    decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve,
                                         NULL, &admission);

    unsigned char frame[zlink::zmp_header_size + 4];
    build_header (frame, zlink::zmp_flag_more, 4);
    memcpy (frame + zlink::zmp_header_size, "body", 4);

    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (
      -1, decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_UINT64 (zlink::zmp_header_size, processed);
    TEST_ASSERT_TRUE (decoder.allocation_backpressured ());
    TEST_ASSERT_EQUAL_UINT32 (4, admission.payload_bytes);
    TEST_ASSERT_TRUE (admission.flags & zlink::msg_t::more);
    TEST_ASSERT_EQUAL_UINT64 (0, decoder.msg ()->size ());

    admission.allow = true;
    TEST_ASSERT_EQUAL_INT (0, decoder.retry_frame_admission ());
    TEST_ASSERT_FALSE (decoder.allocation_backpressured ());
    TEST_ASSERT_EQUAL_INT (2, admission.calls);
    TEST_ASSERT_EQUAL_PTR (&admission, *decoder.frame_reservation_slot ());
    *decoder.frame_reservation_slot () = NULL;

    processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (frame + zlink::zmp_header_size, 4, processed));
    TEST_ASSERT_EQUAL_UINT64 (4, processed);
    TEST_ASSERT_EQUAL_UINT64 (4, decoder.msg ()->size ());
    TEST_ASSERT_EQUAL_MEMORY ("body", decoder.msg ()->data (), 4);
}

void test_admission_retry_consumes_only_current_zero_copy_frame ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    fake_frame_admission_t admission;
    decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve,
                                         NULL, &admission);

    unsigned char *input = NULL;
    size_t input_capacity = 0;
    decoder.get_buffer (&input, &input_capacity);
    const size_t frame_size = zlink::zmp_header_size + 4;
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (2 * frame_size, input_capacity);

    build_header (input, zlink::zmp_flag_more, 4);
    memcpy (input + zlink::zmp_header_size, "body", 4);
    build_header (input + frame_size, 0, 4);
    memcpy (input + frame_size + zlink::zmp_header_size, "next", 4);

    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (
      -1, decoder.decode (input, 2 * frame_size, processed));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_UINT64 (zlink::zmp_header_size, processed);

    admission.allow = true;
    TEST_ASSERT_EQUAL_INT (0, decoder.retry_frame_admission ());

    processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (input + zlink::zmp_header_size,
                         2 * frame_size - zlink::zmp_header_size, processed));
    TEST_ASSERT_EQUAL_UINT64 (4, processed);
    TEST_ASSERT_EQUAL_MEMORY ("body", decoder.msg ()->data (), 4);
    *decoder.frame_reservation_slot () = NULL;

    processed = 0;
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (input + frame_size, frame_size, processed));
    TEST_ASSERT_EQUAL_UINT64 (frame_size, processed);
    TEST_ASSERT_EQUAL_MEMORY ("next", decoder.msg ()->data (), 4);
    *decoder.frame_reservation_slot () = NULL;
}

void test_protocol_control_bypasses_application_admission ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    fake_frame_admission_t admission;
    decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve,
                                         NULL, &admission);

    unsigned char frame[zlink::zmp_header_size];
    build_header (frame, zlink::zmp_flag_control, 0);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_INT (0, admission.calls);
    TEST_ASSERT_FALSE (decoder.allocation_backpressured ());
}

void test_protocol_control_bypasses_application_max_message_size ()
{
    zlink::zmp_decoder_t decoder (64, 1);
    static const unsigned char weight[] = {
      'W', 'E', 'I', 'G', 'H', 'T', 0, 0, 0, 7};
    unsigned char frame[zlink::zmp_header_size + sizeof (weight)];
    build_header (frame, zlink::zmp_flag_control, sizeof (weight));
    memcpy (frame + zlink::zmp_header_size, weight, sizeof (weight));

    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_UINT64 (sizeof (frame), processed);
    TEST_ASSERT_TRUE ((decoder.msg ()->flags () & zlink::msg_t::command) != 0);
    TEST_ASSERT_EQUAL_UINT64 (sizeof (weight), decoder.msg ()->size ());
    TEST_ASSERT_EQUAL_MEMORY (weight, decoder.msg ()->data (), sizeof (weight));
}

void test_protocol_control_respects_internal_body_limit ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    unsigned char frame[zlink::zmp_header_size];
    build_header (frame, zlink::zmp_flag_control,
                  zlink::zmp_max_control_body_size + 1);

    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (-1, decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, errno);
    TEST_ASSERT_EQUAL_UINT8 (zlink::zmp_error_body_too_large,
                             decoder.error_code ());
}

void test_synchronously_discarded_frame_releases_reservation_once ()
{
    zlink::zmp_decoder_t decoder (64, -1);
    fake_frame_admission_t admission;
    admission.allow = true;
    decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve,
                                         &fake_frame_admission_t::release,
                                         &admission);

    unsigned char frame[zlink::zmp_header_size];
    build_header (frame, zlink::zmp_flag_identity, 0);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (frame, sizeof (frame), processed));
    TEST_ASSERT_EQUAL_PTR (&admission, *decoder.frame_reservation_slot ());

    decoder.discard_frame_reservation ();
    TEST_ASSERT_NULL (*decoder.frame_reservation_slot ());
    TEST_ASSERT_EQUAL_INT (1, admission.releases);
    decoder.discard_frame_reservation ();
    TEST_ASSERT_EQUAL_INT (1, admission.releases);
}

void test_metadata_parse_valid ()
{
    std::vector<unsigned char> buf;
    zlink::zmp_metadata::append_property (buf, "Socket-Type", "PAIR", 4);

    zlink::metadata_t::dict_t out;
    const int rc = zlink::zmp_metadata::parse (&buf[0], buf.size (), out);
    TEST_ASSERT_EQUAL_INT (0, rc);
    TEST_ASSERT_EQUAL_STRING ("PAIR", out["Socket-Type"].c_str ());
}

void test_metadata_parse_invalid ()
{
    std::vector<unsigned char> buf;
    zlink::zmp_metadata::append_property (buf, "Socket-Type", "PAIR", 4);
    if (!buf.empty ())
        buf.pop_back ();

    zlink::metadata_t::dict_t out;
    const int rc = zlink::zmp_metadata::parse (&buf[0], buf.size (), out);
    TEST_ASSERT_EQUAL_INT (-1, rc);
    TEST_ASSERT_EQUAL_INT (EPROTO, errno);
}

void test_metadata_add_basic_properties ()
{
    zlink::options_t options;
    options.type = ZLINK_CORE_SOCKET_ROUTER;
    options.transport_lane = zlink::transport_lane_completion;
    options.transport_lane_count = 2;
    options.transport_pair_id = 17;
    options.transport_pair_generation = 23;
    const char *routing_id = "RID";
    memcpy (options.routing_id, routing_id, 3);
    options.routing_id_size = 3;

    std::vector<unsigned char> buf;
    zlink::zmp_metadata::add_basic_properties (options, buf);

    zlink::metadata_t::dict_t out;
    const int rc = zlink::zmp_metadata::parse (&buf[0], buf.size (), out);
    TEST_ASSERT_EQUAL_INT (0, rc);
    TEST_ASSERT_EQUAL_STRING ("ROUTER", out["Socket-Type"].c_str ());
    TEST_ASSERT_EQUAL_STRING ("RID", out["Routing-Id"].c_str ());
    TEST_ASSERT_EQUAL_UINT64 (0, out.count ("Zlink-Pair-Id"));
    TEST_ASSERT_EQUAL_UINT64 (0, out.count ("Zlink-Pair-Generation"));
    TEST_ASSERT_EQUAL_UINT64 (1, out.count ("Zlink-Lane"));
    TEST_ASSERT_EQUAL_UINT64 (1, out["Zlink-Lane"].size ());
    TEST_ASSERT_EQUAL_UINT8 (1,
                             static_cast<unsigned char> (
                               out["Zlink-Lane"][0]));
    TEST_ASSERT_EQUAL_UINT64 (1, out.count ("Zlink-Lane-Count"));
    TEST_ASSERT_EQUAL_UINT64 (1, out["Zlink-Lane-Count"].size ());
    TEST_ASSERT_EQUAL_UINT8 (
      2, static_cast<unsigned char> (out["Zlink-Lane-Count"][0]));

    zlink::transport_lane_t lane = zlink::transport_lane_application;
    TEST_ASSERT_EQUAL_INT (
      1, zlink::zmp_metadata::parse_transport_lane (out, &lane));
    TEST_ASSERT_EQUAL_INT (zlink::transport_lane_completion, lane);
    unsigned char lane_count = 0;
    TEST_ASSERT_EQUAL_INT (
      1, zlink::zmp_metadata::parse_transport_lane_count (
           out, &lane_count));
    TEST_ASSERT_EQUAL_UINT8 (2, lane_count);

    zlink::options_t pair_options;
    pair_options.type = ZLINK_CORE_SOCKET_PAIR;
    std::vector<unsigned char> pair_buf;
    zlink::zmp_metadata::add_basic_properties (pair_options, pair_buf);
    zlink::metadata_t::dict_t pair_out;
    TEST_ASSERT_EQUAL_INT (
      0, zlink::zmp_metadata::parse (&pair_buf[0], pair_buf.size (),
                                     pair_out));
    TEST_ASSERT_EQUAL_UINT64 (0, pair_out.count ("Zlink-Lane"));
    TEST_ASSERT_EQUAL_UINT64 (0, pair_out.count ("Zlink-Lane-Count"));
}

void test_metadata_lane_count_validation ()
{
    zlink::metadata_t::dict_t properties;
    unsigned char lane_count = 0;
    TEST_ASSERT_EQUAL_INT (
      0, zlink::zmp_metadata::parse_transport_lane_count (
           properties, &lane_count));

    properties["Zlink-Lane-Count"] = std::string (1, '\1');
    TEST_ASSERT_EQUAL_INT (
      1, zlink::zmp_metadata::parse_transport_lane_count (
           properties, &lane_count));
    TEST_ASSERT_EQUAL_UINT8 (1, lane_count);
    properties["Zlink-Lane-Count"] = std::string (1, '\2');
    TEST_ASSERT_EQUAL_INT (
      1, zlink::zmp_metadata::parse_transport_lane_count (
           properties, &lane_count));
    TEST_ASSERT_EQUAL_UINT8 (2, lane_count);

    const std::string invalid_values[] = {
      std::string (), std::string (2, '\1'), std::string (1, '\0'),
      std::string (1, '\3')};
    for (size_t i = 0;
         i != sizeof (invalid_values) / sizeof (invalid_values[0]); ++i) {
        properties["Zlink-Lane-Count"] = invalid_values[i];
        errno = 0;
        TEST_ASSERT_EQUAL_INT (
          -1, zlink::zmp_metadata::parse_transport_lane_count (
                properties, &lane_count));
        TEST_ASSERT_EQUAL_INT (EPROTO, errno);
    }
}

void test_transport_lane_count_owner_is_symmetric ()
{
    using zlink::zmp_control::expected_transport_lane_count;
    TEST_ASSERT_EQUAL_UINT8 (
      1, expected_transport_lane_count (ZLINK_CORE_SOCKET_DEALER,
                                        ZLINK_CORE_SOCKET_DEALER));
    TEST_ASSERT_EQUAL_UINT8 (
      1, expected_transport_lane_count (ZLINK_CORE_SOCKET_DEALER,
                                        ZLINK_CORE_SOCKET_ROUTER));
    TEST_ASSERT_EQUAL_UINT8 (
      1, expected_transport_lane_count (ZLINK_CORE_SOCKET_ROUTER,
                                        ZLINK_CORE_SOCKET_DEALER));
    TEST_ASSERT_EQUAL_UINT8 (
      2, expected_transport_lane_count (ZLINK_CORE_SOCKET_ROUTER,
                                        ZLINK_CORE_SOCKET_ROUTER));
    TEST_ASSERT_EQUAL_UINT8 (
      0, expected_transport_lane_count (ZLINK_CORE_SOCKET_PAIR,
                                        ZLINK_CORE_SOCKET_ROUTER));
    TEST_ASSERT_EQUAL_UINT8 (
      expected_transport_lane_count (ZLINK_CORE_SOCKET_DEALER,
                                      ZLINK_CORE_SOCKET_ROUTER),
      expected_transport_lane_count (ZLINK_CORE_SOCKET_ROUTER,
                                      ZLINK_CORE_SOCKET_DEALER));
}

void test_shared_message_allocator_size_checks_overflow ()
{
    std::size_t allocation_size = 0;
    const std::size_t header_size =
      zlink::shared_message_memory_allocator::buffer_header_size_for_test ();
    TEST_ASSERT_TRUE (zlink::shared_message_memory_allocator::allocation_size_for_test (
      64, 2, &allocation_size));
    TEST_ASSERT_EQUAL_UINT64 (
      64 + header_size + 2 * sizeof (zlink::msg_t::content_t),
      allocation_size);

    const std::size_t max_size = std::numeric_limits<std::size_t>::max ();
    TEST_ASSERT_FALSE (zlink::shared_message_memory_allocator::allocation_size_for_test (
      64, max_size / sizeof (zlink::msg_t::content_t) + 1, &allocation_size));

    TEST_ASSERT_FALSE (zlink::shared_message_memory_allocator::allocation_size_for_test (
      max_size - header_size + 1, 0, &allocation_size));

    TEST_ASSERT_FALSE (zlink::shared_message_memory_allocator::allocation_size_for_test (
      max_size - header_size, 1, &allocation_size));
}

void test_shared_message_allocator_reuses_one_lifecycle_owned_spare ()
{
    zlink::shared_message_memory_allocator allocator (128, 4);

    unsigned char *const first_data = allocator.allocate ();
    zlink::msg_t first;
    init_allocator_backed_message (allocator, first_data, &first);

    unsigned char *const second_data = allocator.allocate ();
    zlink::msg_t second;
    init_allocator_backed_message (allocator, second_data, &second);

    unsigned char *const third_data = allocator.allocate ();
    zlink::msg_t third;
    init_allocator_backed_message (allocator, third_data, &third);

    TEST_ASSERT_EQUAL_INT (0, first.close ());
    TEST_ASSERT_EQUAL_UINT64 (1, allocator.cached_buffer_count_for_test ());

    // A second returned block is freed instead of growing the cache.
    TEST_ASSERT_EQUAL_INT (0, second.close ());
    TEST_ASSERT_EQUAL_UINT64 (1, allocator.cached_buffer_count_for_test ());

    // The current block is still message-owned, so the next read takes the
    // one spare that came from the first block.
    TEST_ASSERT_EQUAL_PTR (first_data, allocator.allocate ());
    TEST_ASSERT_EQUAL_UINT64 (0, allocator.cached_buffer_count_for_test ());

    TEST_ASSERT_EQUAL_INT (0, third.close ());
}

void test_shared_message_allocator_rejects_mismatched_spare_capacity ()
{
    zlink::shared_message_memory_allocator allocator (64, 2, 128);

    unsigned char *const small_data = allocator.allocate ();
    zlink::msg_t initial_message;
    init_allocator_backed_message (allocator, small_data, &initial_message);

    allocator.set_allocation_size (128);
    unsigned char *const large_data = allocator.allocate ();
    zlink::msg_t large;
    init_allocator_backed_message (allocator, large_data, &large);

    TEST_ASSERT_EQUAL_INT (0, initial_message.close ());
    TEST_ASSERT_EQUAL_UINT64 (1, allocator.cached_buffer_count_for_test ());

    unsigned char *const current_data = allocator.allocate ();
    TEST_ASSERT_NOT_NULL (current_data);
    zlink::msg_t current;
    init_allocator_backed_message (allocator, current_data, &current);
    TEST_ASSERT_EQUAL_UINT64 (128, allocator.allocation_size ());
    TEST_ASSERT_EQUAL_UINT64 (0, allocator.cached_buffer_count_for_test ());

    TEST_ASSERT_EQUAL_INT (0, large.close ());
    // Read and payload storage now share one exact-capacity spare, including
    // grown blocks. Reuse must still consume the only slot.
    TEST_ASSERT_EQUAL_UINT64 (1, allocator.cached_buffer_count_for_test ());
    TEST_ASSERT_EQUAL_PTR (large_data, allocator.allocate ());
    TEST_ASSERT_EQUAL_UINT64 (0, allocator.cached_buffer_count_for_test ());
    TEST_ASSERT_EQUAL_INT (0, current.close ());
}

void test_large_payload_spare_preserves_live_input_and_cross_thread_close ()
{
    zlink::shared_message_memory_allocator allocator (128, 4);
    unsigned char *const input = allocator.allocate ();
    memset (input, 0x5a, 128);

    zlink::msg_t first;
    TEST_ASSERT_EQUAL_INT (0, allocator.allocate_message (&first, 65537));
    TEST_ASSERT_TRUE (first.is_zcmsg ());
    void *const payload = first.data ();
    memset (payload, 0x37, first.size ());
    TEST_ASSERT_EQUAL_PTR (input, allocator.data ());
    for (size_t i = 0; i != 128; ++i)
        TEST_ASSERT_EQUAL_UINT8 (0x5a, input[i]);

    int close_rc = -1;
    std::thread closer ([&] { close_rc = first.close (); });
    closer.join ();
    TEST_ASSERT_EQUAL_INT (0, close_rc);
    TEST_ASSERT_EQUAL_UINT64 (1, allocator.cached_buffer_count_for_test ());
    zlink::msg_t second;
    TEST_ASSERT_EQUAL_INT (0, allocator.allocate_message (&second, 65537));
    TEST_ASSERT_EQUAL_PTR (payload, second.data ());
    TEST_ASSERT_EQUAL_UINT64 (0, allocator.cached_buffer_count_for_test ());
    TEST_ASSERT_EQUAL_INT (0, second.close ());
}

void test_large_payload_outlives_decoder_allocator ()
{
    zlink::msg_t survivor;
    {
        zlink::shared_message_memory_allocator allocator (128, 4);
        allocator.allocate ();
        TEST_ASSERT_EQUAL_INT (0, allocator.allocate_message (&survivor, 65536));
        memset (survivor.data (), 0x42, survivor.size ());
    }
    const unsigned char *data =
      static_cast<const unsigned char *> (survivor.data ());
    for (size_t i = 0; i != survivor.size (); ++i)
        TEST_ASSERT_EQUAL_UINT8 (0x42, data[i]);
    TEST_ASSERT_EQUAL_INT (0, survivor.close ());
}

void test_large_payload_admission_retry_preserves_transport_chunk ()
{
    zlink::zmp_decoder_t decoder (128, -1);
    fake_frame_admission_t admission;
    decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve,
                                         NULL, &admission);
    unsigned char *input = NULL;
    size_t capacity = 0;
    decoder.get_buffer (&input, &capacity);
    build_header (input, 0, 65537);
    memset (input + zlink::zmp_header_size, 0x63,
            capacity - zlink::zmp_header_size);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (-1, decoder.decode (input, capacity, processed));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_UINT64 (zlink::zmp_header_size, processed);
    admission.allow = true;
    TEST_ASSERT_EQUAL_INT (0, decoder.retry_frame_admission ());
    const size_t prefix = capacity - processed;
    TEST_ASSERT_EQUAL_INT (0, decoder.decode (input + processed, prefix, processed));
    TEST_ASSERT_EQUAL_UINT64 (prefix, processed);
    decoder.get_buffer (&input, &capacity);
    TEST_ASSERT_EQUAL_UINT64 (65537 - prefix, capacity);
    memset (input, 0x63, capacity);
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (input, capacity, processed));
    TEST_ASSERT_EQUAL_UINT64 (capacity, processed);
    const unsigned char *data =
      static_cast<const unsigned char *> (decoder.msg ()->data ());
    for (size_t i = 0; i != 65537; ++i)
        TEST_ASSERT_EQUAL_UINT8 (0x63, data[i]);
    *decoder.frame_reservation_slot () = NULL;

    decoder.get_buffer (&input, &capacity);
    build_header (input, 0, 4);
    memcpy (input + zlink::zmp_header_size, "next", 4);
    TEST_ASSERT_EQUAL_INT (
      1, decoder.decode (input, zlink::zmp_header_size + 4, processed));
    TEST_ASSERT_EQUAL_MEMORY ("next", decoder.msg ()->data (), 4);
    *decoder.frame_reservation_slot () = NULL;
}

void test_large_payload_close_races_allocator_shutdown ()
{
    for (int iteration = 0; iteration != 32; ++iteration) {
        zlink::shared_message_memory_allocator *allocator =
          new zlink::shared_message_memory_allocator (128, 4);
        zlink::msg_t survivor;
        TEST_ASSERT_EQUAL_INT (0, allocator->allocate_message (&survivor, 65537));
        std::atomic<bool> start (false);
        int close_rc = -1;
        std::thread closer ([&] {
            while (!start.load (std::memory_order_acquire))
                std::this_thread::yield ();
            close_rc = survivor.close ();
        });
        start.store (true, std::memory_order_release);
        delete allocator;
        closer.join ();
        TEST_ASSERT_EQUAL_INT (0, close_rc);
    }
}

void test_payload_spare_does_not_shorten_read_content_storage ()
{
    zlink::shared_message_memory_allocator allocator (65536, 2);
    allocator.allocate ();
    allocator.deallocate ();

    zlink::msg_t payload;
    TEST_ASSERT_EQUAL_INT (0, allocator.allocate_message (&payload, 65536));
    TEST_ASSERT_EQUAL_INT (0, payload.close ());

    // The payload's one-record spare must not back a two-record read batch,
    // even though both have exactly the same payload capacity.
    unsigned char *const input = allocator.allocate ();
    zlink::msg_t first;
    zlink::msg_t second;
    init_allocator_backed_message (allocator, input, &first);
    init_allocator_backed_message (allocator, input + 64, &second);
    TEST_ASSERT_EQUAL_INT (0, first.close ());
    TEST_ASSERT_EQUAL_INT (0, second.close ());
}

void test_large_payload_allocation_overflow_returns_enomem ()
{
    const size_t maximum = std::numeric_limits<size_t>::max ();
    zlink::shared_message_memory_allocator allocator (128, 4);
    zlink::msg_t message;
    TEST_ASSERT_EQUAL_INT (-1, allocator.allocate_message (&message, maximum));
    TEST_ASSERT_EQUAL_INT (ENOMEM, errno);
}

void test_shared_message_allocator_cross_thread_recycle_is_synchronized ()
{
    zlink::shared_message_memory_allocator allocator (128, 3);

    unsigned char *const first_data = allocator.allocate ();
    zlink::msg_t first;
    init_allocator_backed_message (allocator, first_data, &first);

    unsigned char *const second_data = allocator.allocate ();
    zlink::msg_t second;
    init_allocator_backed_message (allocator, second_data, &second);

    int close_rc = -1;
    std::thread closer ([&first, &close_rc] () { close_rc = first.close (); });
    TEST_ASSERT_NOT_NULL (allocator.allocate ());
    closer.join ();

    TEST_ASSERT_EQUAL_INT (0, close_rc);
    TEST_ASSERT_EQUAL_INT (0, second.close ());
    TEST_ASSERT_EQUAL_UINT64 (1, allocator.cached_buffer_count_for_test ());
}

void test_shared_message_allocator_state_outlives_decoder_owner ()
{
    zlink::msg_t survivor;
    zlink::shared_message_memory_allocator *allocator =
      new zlink::shared_message_memory_allocator (128, 1);
    unsigned char *const data = allocator->allocate ();
    init_allocator_backed_message (*allocator, data, &survivor);

    delete allocator;

    // The detached buffer owns the recycle state until its final message is
    // closed; this must remain valid after the decoder-side owner is gone.
    TEST_ASSERT_EQUAL_INT (0, survivor.close ());
}

void test_shared_message_allocator_shutdown_races_final_close ()
{
    for (std::size_t i = 0; i != 64; ++i) {
        zlink::msg_t survivor;
        zlink::shared_message_memory_allocator *allocator =
          new zlink::shared_message_memory_allocator (128, 1);
        unsigned char *const data = allocator->allocate ();
        init_allocator_backed_message (*allocator, data, &survivor);
        // Detach the first block so survivor.close() is its final owner and
        // races CLOSED publication rather than only the buffer refcount.
        (void) allocator->allocate ();

        std::atomic<bool> start (false);
        int close_rc = -1;
        std::thread closer ([&survivor, &start, &close_rc] () {
            while (!start.load (std::memory_order_acquire))
                std::this_thread::yield ();
            close_rc = survivor.close ();
        });

        start.store (true, std::memory_order_release);
        if (i % 2 == 0)
            std::this_thread::yield ();
        delete allocator;
        closer.join ();

        TEST_ASSERT_EQUAL_INT (0, close_rc);
    }
}

//  Reads a stream of frames through a decoder the way the engine does: ask for
//  a buffer, fill it with what has arrived, then decode until it is empty.
class frame_reader_t
{
  public:
    static const size_t base_read = 8192;
    static const size_t max_read = 131072;
    static const size_t everything = static_cast<size_t> (-1);

    explicit frame_reader_t (size_t max_read_size_) :
        largest_buffer_read (0),
        last_buffer_read (0),
        last_direct_read (0),
        delivered (0),
        refused (0),
        _decoder (max_read_size_, -1),
        _refuse_admission (false),
        _pos (0),
        _block (NULL),
        _block_size (0)
    {
        _admission.allow = true;
        _decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve, NULL, &_admission);
    }

    //  Every frame is refused once before it is admitted.
    void refuse_each_frame_once () { _refuse_admission = true; }

    void append (size_t body_size_, size_t count_ = 1)
    {
        for (; count_ != 0; --count_) {
            unsigned char header[zlink::zmp_header_size];
            build_header (header, 0, static_cast<uint32_t> (body_size_));
            _stream.insert (_stream.end (), header, header + sizeof header);
            _bodies.push_back (std::make_pair (_stream.size (), body_size_));
            for (size_t i = 0; i != body_size_; ++i)
                _stream.push_back (
                  static_cast<unsigned char> (i * 7 + i / 251 + _bodies.size () * 31));
        }
    }

    bool pending () const { return _pos != _stream.size (); }

    //  One transport read that finds arrived_ bytes. Returns the size asked for.
    //  A buffer read that goes on in the block of the one before it is counted
    //  with the size of that block.
    size_t read (size_t arrived_)
    {
        unsigned char *data = NULL;
        size_t size = 0;
        _decoder.get_buffer (&data, &size);

        const uintptr_t target = reinterpret_cast<uintptr_t> (data);
        const uintptr_t block_addr = reinterpret_cast<uintptr_t> (_block);
        const bool continued =
          _block != NULL && target > block_addr && target + size == block_addr + _block_size;
        const uintptr_t body = reinterpret_cast<uintptr_t> (_decoder.msg ()->data ());
        const bool direct =
          !continued && target >= body && target < body + _decoder.msg ()->size ();
        last_direct_read = 0;
        if (direct) {
            last_direct_read = size;
        } else {
            if (!continued) {
                _block = data;
                _block_size = size;
            }
            last_buffer_read = _block_size;
            largest_buffer_read = std::max (largest_buffer_read, _block_size);
        }

        const size_t filled = std::min (size, std::min (arrived_, _stream.size () - _pos));
        memcpy (data, &_stream[_pos], filled);
        _pos += filled;
        decode (data, filled);
        return direct ? size : _block_size;
    }

    //  Input the engine still holds in its handshake buffer. It copies what is
    //  left into the decoder again after every message and every refusal.
    void read_from_handshake_buffer (size_t arrived_)
    {
        while (arrived_ != 0) {
            unsigned char *data = NULL;
            size_t size = 0;
            _decoder.get_buffer (&data, &size);
            size = std::min (size, arrived_);
            memcpy (data, &_stream[_pos], size);
            _decoder.resize_buffer (size);
            const size_t processed = decode_once (data, size);
            _pos += processed;
            arrived_ -= processed;
        }
    }

    void read_all (size_t arrived_)
    {
        while (pending ())
            read (arrived_);
    }

    //  Every test ends here: it also closes the messages that are still open.
    void check_all_delivered ()
    {
        TEST_ASSERT_EQUAL_UINT64 (_bodies.size (), delivered);
        TEST_ASSERT_EQUAL_UINT64 (_refuse_admission ? _bodies.size () : 0, refused);
        while (!_held.empty ())
            close_oldest ();
    }

    size_t largest_buffer_read;
    size_t last_buffer_read;
    size_t last_direct_read;
    size_t delivered;
    size_t refused;

  private:
    void decode (unsigned char *data_, size_t size_)
    {
        while (size_ != 0) {
            const size_t processed = decode_once (data_, size_);
            data_ += processed;
            size_ -= processed;
        }
    }

    size_t decode_once (unsigned char *data_, size_t size_)
    {
        size_t processed = 0;
        _admission.allow = !_refuse_admission;
        int rc = _decoder.decode (data_, size_, processed);
        if (rc == -1) {
            TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
            TEST_ASSERT_TRUE (_decoder.allocation_backpressured ());
            ++refused;
            _admission.allow = true;
            rc = _decoder.retry_frame_admission ();
        }
        if (rc == 1)
            deliver ();
        else
            TEST_ASSERT_EQUAL_INT (0, rc);
        return processed;
    }

    void deliver ()
    {
        *_decoder.frame_reservation_slot () = NULL;
        TEST_ASSERT_LESS_THAN_UINT64 (_bodies.size (), delivered);
        zlink::msg_t *const msg = new zlink::msg_t ();
        TEST_ASSERT_EQUAL_INT (0, msg->init ());
        TEST_ASSERT_EQUAL_INT (0, msg->move (*_decoder.msg ()));
        check_body (*msg, delivered);
        ++delivered;
        _held.push_back (msg);
        if (_held.size () > 5)
            close_oldest ();
    }

    //  A message stays open while later reads change the block, so its body is
    //  checked again right before it closes.
    void close_oldest ()
    {
        check_body (*_held.front (), delivered - _held.size ());
        TEST_ASSERT_EQUAL_INT (0, _held.front ()->close ());
        delete _held.front ();
        _held.erase (_held.begin ());
    }

    void check_body (zlink::msg_t &msg_, size_t index_)
    {
        TEST_ASSERT_EQUAL_UINT64 (_bodies[index_].second, msg_.size ());
        TEST_ASSERT_TRUE (msg_.size () == 0
                          || memcmp (&_stream[_bodies[index_].first], msg_.data (), msg_.size ())
                               == 0);
    }

    fake_frame_admission_t _admission;
    zlink::zmp_decoder_t _decoder;
    bool _refuse_admission;
    std::vector<unsigned char> _stream;
    std::vector<std::pair<size_t, size_t>> _bodies;
    std::vector<zlink::msg_t *> _held;
    size_t _pos;
    unsigned char *_block;
    size_t _block_size;
};

const size_t frame_reader_t::base_read;
const size_t frame_reader_t::max_read;
const size_t frame_reader_t::everything;

static void append_alternating_sizes (frame_reader_t &reader_)
{
    for (int i = 0; i != 2; ++i) {
        reader_.append (0);
        reader_.append (1000, 200);
        reader_.append (65536, 3);
        reader_.append (20, 600);
        reader_.append (200000);
        reader_.append (40000, 3);
    }
}

//  Reads two whole 65536 byte messages, so the next read starts at a header.
static void read_two_large_messages (frame_reader_t &reader_)
{
    const size_t tail = 2 * (zlink::zmp_header_size + 65536) - frame_reader_t::max_read;
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::max_read, reader_.read (frame_reader_t::everything));
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::base_read, reader_.read (tail));
    TEST_ASSERT_EQUAL_UINT64 (2, reader_.delivered);
}

void test_reads_without_a_large_body_always_ask_for_the_maximum ()
{
    const size_t arrivals[] = {frame_reader_t::everything, 1, 8191, 8192, 40000};
    frame_reader_t reader (frame_reader_t::max_read);
    for (int i = 0; i != 4; ++i) {
        reader.append (0);
        reader.append (20, 500);
        reader.append (1000, 100);
        reader.append (16384, 10);
        reader.append (32767, 5);
    }
    for (size_t i = 0; reader.pending (); ++i)
        TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::max_read, reader.read (arrivals[i % 5]));
    reader.check_all_delivered ();
}

void test_large_bodies_are_read_directly_after_a_base_read ()
{
    frame_reader_t reader (frame_reader_t::max_read);
    reader.append (65536, 5);
    read_two_large_messages (reader);

    while (reader.pending ()) {
        TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::base_read,
                                  reader.read (frame_reader_t::everything));
        const size_t body_left = zlink::zmp_header_size + 65536 - frame_reader_t::base_read;
        TEST_ASSERT_EQUAL_UINT64 (body_left, reader.read (frame_reader_t::everything));
        TEST_ASSERT_EQUAL_UINT64 (body_left, reader.last_direct_read);
    }
    reader.check_all_delivered ();
}

//  The block already keeps this body when the rest of it arrives.
void test_large_body_kept_by_its_block_is_completed_directly ()
{
    frame_reader_t reader (frame_reader_t::max_read);
    reader.append (40000, 2);
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::max_read, reader.read (20000));
    const size_t body_left = zlink::zmp_header_size + 40000 - 20000;
    TEST_ASSERT_EQUAL_UINT64 (body_left, reader.read (frame_reader_t::everything));
    TEST_ASSERT_EQUAL_UINT64 (body_left, reader.last_direct_read);
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::base_read, reader.read (frame_reader_t::everything));
    reader.read_all (frame_reader_t::everything);
    reader.check_all_delivered ();
}

void test_read_size_does_not_change_while_input_is_left ()
{
    zlink::zmp_decoder_t decoder (frame_reader_t::max_read, -1);
    unsigned char *input = NULL;
    size_t size = 0;
    decoder.get_buffer (&input, &size);
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::max_read, size);
    const size_t large_frame = zlink::zmp_header_size + 40000;
    const size_t small_frame = zlink::zmp_header_size + 4;
    memset (input, 0, large_frame + small_frame);
    build_header (input, 0, 40000);
    build_header (input + large_frame, 0, 4);
    size_t processed = 0;
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (input, large_frame + small_frame, processed));
    TEST_ASSERT_EQUAL_UINT64 (large_frame, processed);

    //  The read goes on in the same block, at the input that is left.
    unsigned char *next = NULL;
    decoder.get_buffer (&next, &size);
    TEST_ASSERT_EQUAL_PTR (input + large_frame, next);
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::max_read - large_frame, size);

    //  The input that is left is the next buffer read. It holds no large body
    //  and no message holds the block any more, so the whole block is read.
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (next, small_frame, processed));
    decoder.get_buffer (&next, &size);
    TEST_ASSERT_EQUAL_PTR (input, next);
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::max_read, size);
}

void test_read_size_grows_only_after_a_full_read_of_small_messages ()
{
    frame_reader_t reader (frame_reader_t::max_read);
    reader.append (65536, 2);
    reader.append (100, 4000);
    read_two_large_messages (reader);

    //  Reads that leave room in the buffer do not grow it.
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::base_read, reader.read (1));
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::base_read,
                              reader.read (frame_reader_t::base_read - 1));
    //  A full one does, and a short read afterwards does not shrink it.
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::base_read, reader.read (frame_reader_t::base_read));
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::max_read, reader.read (1));
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::max_read, reader.read (frame_reader_t::everything));
    reader.read_all (frame_reader_t::everything);
    reader.check_all_delivered ();
}

void test_short_tail_of_a_large_body_does_not_grow_the_read ()
{
    frame_reader_t reader (frame_reader_t::max_read);
    reader.append (65536, 3);
    read_two_large_messages (reader);

    reader.read (frame_reader_t::everything);
    //  All but 100 bytes of the body arrive, so the tail is a buffer read.
    const size_t body_left = zlink::zmp_header_size + 65536 - frame_reader_t::base_read;
    TEST_ASSERT_EQUAL_UINT64 (body_left, reader.read (body_left - 100));
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::base_read, reader.read (100));
    reader.append (100);
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::base_read, reader.read (frame_reader_t::everything));
    reader.check_all_delivered ();
}

void test_alternating_sizes_keep_content_and_order ()
{
    const size_t arrivals[] = {1, 7, frame_reader_t::base_read - 1, frame_reader_t::everything};
    const size_t arrival_count = sizeof arrivals / sizeof arrivals[0];

    for (int refuse = 0; refuse != 2; ++refuse) {
        for (size_t i = 0; i != arrival_count; ++i) {
            frame_reader_t reader (frame_reader_t::max_read);
            if (refuse)
                reader.refuse_each_frame_once ();
            append_alternating_sizes (reader);
            reader.read_all (arrivals[i]);
            reader.check_all_delivered ();
        }

        //  Full and short reads in turn, so short ones meet both sizes.
        frame_reader_t reader (frame_reader_t::max_read);
        if (refuse)
            reader.refuse_each_frame_once ();
        append_alternating_sizes (reader);
        size_t shrinks = 0;
        size_t grows = 0;
        size_t previous = 0;
        for (size_t i = 0; reader.pending (); ++i) {
            reader.read (i % 3 == 0 ? arrivals[i / 3 % arrival_count] : frame_reader_t::everything);
            if (previous != 0 && reader.last_buffer_read < previous)
                ++shrinks;
            if (previous != 0 && reader.last_buffer_read > previous)
                ++grows;
            previous = reader.last_buffer_read;
        }
        reader.check_all_delivered ();
        TEST_ASSERT_GREATER_THAN_UINT64 (1, shrinks);
        TEST_ASSERT_GREATER_THAN_UINT64 (1, grows);
    }
}

void test_base_maximum_never_changes_the_read_size ()
{
    frame_reader_t reader (frame_reader_t::base_read);
    append_alternating_sizes (reader);
    while (reader.pending ()) {
        reader.read (frame_reader_t::everything);
        TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::base_read, reader.last_buffer_read);
    }
    reader.check_all_delivered ();
}

void test_large_body_refused_in_the_handshake_buffer_keeps_the_input ()
{
    for (int refuse = 0; refuse != 2; ++refuse) {
        frame_reader_t reader (frame_reader_t::max_read);
        if (refuse)
            reader.refuse_each_frame_once ();
        reader.append (100, 2);
        reader.append (65536, 2);
        reader.append (100, 3000);
        reader.read_from_handshake_buffer (300);
        //  The large body has started, and it is the third frame.
        TEST_ASSERT_EQUAL_UINT64 (refuse ? 3 : 0, reader.refused);
        reader.read_all (frame_reader_t::everything);
        reader.check_all_delivered ();
        TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::max_read, reader.last_buffer_read);
    }
}

//  The first read asks for the maximum; what it contained decides the others.
static void check_read_size_after_body (size_t body_size_, size_t read_size_)
{
    frame_reader_t reader (frame_reader_t::max_read);
    reader.append (body_size_, 12);
    TEST_ASSERT_EQUAL_UINT64 (frame_reader_t::max_read, reader.read (frame_reader_t::everything));
    reader.largest_buffer_read = 0;
    reader.read_all (frame_reader_t::everything);
    TEST_ASSERT_EQUAL_UINT64 (read_size_, reader.largest_buffer_read);
    reader.check_all_delivered ();
}

void test_body_of_24576_keeps_the_maximum_read ()
{
    check_read_size_after_body (24576, frame_reader_t::max_read);
}

//  A body of a quarter of the largest read is the first large one.
void test_body_just_below_a_quarter_of_the_maximum_keeps_the_maximum_read ()
{
    check_read_size_after_body (32767, frame_reader_t::max_read);
}

void test_body_of_a_quarter_of_the_maximum_uses_the_base_read ()
{
    check_read_size_after_body (32768, frame_reader_t::base_read);
}

//  A body of half the largest read is the first one its block cannot keep.
void test_body_just_below_half_the_maximum_uses_the_base_read ()
{
    check_read_size_after_body (65535, frame_reader_t::base_read);
}

void test_body_of_half_the_maximum_uses_the_base_read ()
{
    check_read_size_after_body (65536, frame_reader_t::base_read);
}

void test_body_just_above_half_the_maximum_uses_the_base_read ()
{
    check_read_size_after_body (65537, frame_reader_t::base_read);
}

void test_body_of_the_maximum_uses_the_base_read ()
{
    check_read_size_after_body (131072, frame_reader_t::base_read);
}

//  Writes one frame and returns its size.
static size_t put_frame (unsigned char *data_, size_t body_size_, unsigned char fill_)
{
    build_header (data_, 0, static_cast<uint32_t> (body_size_));
    memset (data_ + zlink::zmp_header_size, fill_, body_size_);
    return zlink::zmp_header_size + body_size_;
}

//  Takes the decoded message out of the decoder the way a pipe does.
static void take_message (zlink::zmp_decoder_t &decoder_, zlink::msg_t *msg_)
{
    TEST_ASSERT_EQUAL_INT (0, msg_->init ());
    TEST_ASSERT_EQUAL_INT (0, msg_->move (*decoder_.msg ()));
    *decoder_.frame_reservation_slot () = NULL;
}

static void check_body_and_close (zlink::msg_t *msg_, size_t size_, unsigned char fill_)
{
    TEST_ASSERT_EQUAL_UINT64 (size_, msg_->size ());
    const unsigned char *const body = static_cast<const unsigned char *> (msg_->data ());
    for (size_t i = 0; i != size_; ++i)
        TEST_ASSERT_EQUAL_UINT8 (fill_, body[i]);
    TEST_ASSERT_EQUAL_INT (0, msg_->close ());
}

static bool outside_block (const unsigned char *data_, const unsigned char *block_, size_t size_)
{
    const uintptr_t addr = reinterpret_cast<uintptr_t> (data_);
    const uintptr_t start = reinterpret_cast<uintptr_t> (block_);
    return addr < start || addr >= start + size_;
}

static const size_t tail_block_size = 4096;
static const size_t tail_body_size = 64;
static const size_t tail_frame_size = zlink::zmp_header_size + tail_body_size;

//  Every read finds one small frame and every message stays open.
void test_read_goes_on_behind_the_messages_its_block_holds ()
{
    zlink::zmp_decoder_t decoder (tail_block_size, -1);
    zlink::msg_t held[64];
    size_t count = 0;
    size_t processed = 0;

    unsigned char *block = NULL;
    size_t size = 0;
    decoder.get_buffer (&block, &size);
    TEST_ASSERT_EQUAL_UINT64 (tail_block_size, size);

    unsigned char *read = block;
    while (!outside_block (read, block, tail_block_size)) {
        TEST_ASSERT_EQUAL_PTR (block + count * tail_frame_size, read);
        TEST_ASSERT_EQUAL_UINT64 (tail_block_size - count * tail_frame_size, size);
        put_frame (read, tail_body_size, static_cast<unsigned char> (count + 1));
        TEST_ASSERT_EQUAL_INT (1, decoder.decode (read, tail_frame_size, processed));
        TEST_ASSERT_EQUAL_PTR (read + zlink::zmp_header_size, decoder.msg ()->data ());
        take_message (decoder, &held[count++]);
        decoder.get_buffer (&read, &size);
    }

    //  The block is left when its rest cannot take another read like the last.
    TEST_ASSERT_EQUAL_UINT64 (tail_block_size / tail_frame_size, count);
    TEST_ASSERT_EQUAL_UINT64 (tail_block_size, size);
    memset (read, 0xee, size);

    for (size_t i = 0; i != count; ++i)
        check_body_and_close (&held[i], tail_body_size, static_cast<unsigned char> (i + 1));
}

//  The engine stops in the middle of a read and asks for a buffer while input
//  is left: that input stays where it is and the next read follows it.
void test_input_left_to_decode_is_read_on_in_place ()
{
    zlink::zmp_decoder_t decoder (tail_block_size, -1);
    zlink::msg_t held[4];
    size_t processed = 0;

    unsigned char *block = NULL;
    size_t size = 0;
    decoder.get_buffer (&block, &size);
    for (size_t i = 0; i != 3; ++i)
        put_frame (block + i * tail_frame_size, tail_body_size, static_cast<unsigned char> (i + 1));
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (block, 3 * tail_frame_size, processed));
    TEST_ASSERT_EQUAL_UINT64 (tail_frame_size, processed);
    take_message (decoder, &held[0]);
    const size_t left = 2 * tail_frame_size;

    unsigned char *read = NULL;
    decoder.get_buffer (&read, &size);
    TEST_ASSERT_EQUAL_PTR (block + tail_frame_size, read);
    TEST_ASSERT_EQUAL_UINT64 (tail_block_size - tail_frame_size, size);

    //  The read fills the buffer after the input that is left.
    put_frame (read + left, tail_body_size, 4);
    for (size_t i = 1; i != 4; ++i) {
        TEST_ASSERT_EQUAL_INT (1, decoder.decode (read + (i - 1) * tail_frame_size,
                                                  (4 - i) * tail_frame_size, processed));
        TEST_ASSERT_EQUAL_UINT64 (tail_frame_size, processed);
        take_message (decoder, &held[i]);
    }
    for (size_t i = 0; i != 4; ++i)
        check_body_and_close (&held[i], tail_body_size, static_cast<unsigned char> (i + 1));
}

//  first_read_ bytes arrive, the first message is taken and the rest is left.
//  The rest of the block is not larger than what is left plus one more read
//  like it, so the next read gets a block that takes the input and more.
static void check_left_input_moves_to_a_new_block (size_t first_read_)
{
    zlink::zmp_decoder_t decoder (tail_block_size, -1);
    zlink::msg_t held[64];
    size_t count = 0;
    size_t processed = 0;

    unsigned char *block = NULL;
    size_t size = 0;
    decoder.get_buffer (&block, &size);
    size_t frames = 0;
    size_t filled = 0;
    for (; filled + tail_frame_size <= first_read_; filled += tail_frame_size)
        put_frame (block + filled, tail_body_size, static_cast<unsigned char> (++frames));
    //  A shorter last frame ends the read exactly at first_read_.
    const size_t last_body = first_read_ - filled - zlink::zmp_header_size;
    put_frame (block + filled, last_body, static_cast<unsigned char> (++frames));

    TEST_ASSERT_EQUAL_INT (1, decoder.decode (block, first_read_, processed));
    take_message (decoder, &held[count++]);
    const size_t left = first_read_ - processed;

    unsigned char *read = NULL;
    decoder.get_buffer (&read, &size);
    TEST_ASSERT_TRUE (outside_block (read, block, tail_block_size));
    TEST_ASSERT_GREATER_THAN_UINT64 (left, size);

    //  The engine moves the input to the start of the new buffer.
    memmove (read, block + processed, left);
    memset (block + processed, 0xee, left);
    for (size_t offset = 0; offset != left; offset += processed) {
        TEST_ASSERT_EQUAL_INT (1, decoder.decode (read + offset, left - offset, processed));
        take_message (decoder, &held[count++]);
    }
    TEST_ASSERT_EQUAL_UINT64 (frames, count);
    for (size_t i = 0; i + 1 != count; ++i)
        check_body_and_close (&held[i], tail_body_size, static_cast<unsigned char> (i + 1));
    check_body_and_close (&held[count - 1], last_body, static_cast<unsigned char> (count));
}

void test_input_left_by_a_read_that_filled_the_block_moves_to_a_new_block ()
{
    check_left_input_moves_to_a_new_block (tail_block_size);
}

void test_input_left_that_leaves_no_room_for_another_read_moves_to_a_new_block ()
{
    check_left_input_moves_to_a_new_block (3000);
}

//  Small messages are copied out of the block, so no message holds it.
void test_block_no_message_holds_is_read_from_its_start_again ()
{
    zlink::zmp_decoder_t decoder (tail_block_size, -1);
    zlink::msg_t held[2];
    size_t processed = 0;

    unsigned char *block = NULL;
    size_t size = 0;
    decoder.get_buffer (&block, &size);
    const size_t frame_size = put_frame (block, 20, 1);
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (block, frame_size, processed));
    take_message (decoder, &held[0]);

    unsigned char *read = NULL;
    decoder.get_buffer (&read, &size);
    TEST_ASSERT_EQUAL_PTR (block, read);
    TEST_ASSERT_EQUAL_UINT64 (tail_block_size, size);
    put_frame (read, 20, 2);
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (read, frame_size, processed));
    take_message (decoder, &held[1]);

    check_body_and_close (&held[0], 20, 1);
    check_body_and_close (&held[1], 20, 2);
}

//  The rest of the block could hold three more messages. With one content
//  record left the read leaves the block; with three it goes on in it.
void test_read_goes_on_only_with_a_content_record_for_every_message_of_the_rest ()
{
    const size_t used = 41;
    {
        zlink::shared_message_memory_allocator allocator (128, 2);
        unsigned char *const block = allocator.allocate ();
        memset (block, 0x11, 128);
        zlink::msg_t first;
        init_allocator_backed_message (allocator, block, &first);

        unsigned char *const read = allocator.allocate_after (block + used, 0);
        TEST_ASSERT_TRUE (outside_block (read, block, 128));
        memset (read, 0x22, 128);
        zlink::msg_t second;
        init_allocator_backed_message (allocator, read, &second);

        const unsigned char *const body = static_cast<const unsigned char *> (first.data ());
        for (size_t i = 0; i != first.size (); ++i)
            TEST_ASSERT_EQUAL_UINT8 (0x11, body[i]);
        TEST_ASSERT_EQUAL_INT (0, first.close ());
        TEST_ASSERT_EQUAL_INT (0, second.close ());
    }
    {
        zlink::shared_message_memory_allocator allocator (128, 4);
        unsigned char *const block = allocator.allocate ();
        zlink::msg_t messages[4];
        init_allocator_backed_message (allocator, block, &messages[0]);

        unsigned char *const read = allocator.allocate_after (block + used, 0);
        TEST_ASSERT_EQUAL_PTR (block + used, read);
        TEST_ASSERT_EQUAL_PTR (block, allocator.data ());
        TEST_ASSERT_EQUAL_UINT64 (128, allocator.size ());
        for (size_t i = 1; i != 4; ++i)
            init_allocator_backed_message (
              allocator, read + (i - 1) * zlink::msg_t::max_vsm_size, &messages[i]);
        for (size_t i = 0; i != 4; ++i)
            TEST_ASSERT_EQUAL_INT (0, messages[i].close ());
    }
}

//  A frame is refused in the rest of the block and admitted later, as when
//  the input stops and starts again. Nothing is read in between.
void test_frame_refused_in_the_rest_of_a_block_is_admitted_in_place ()
{
    zlink::zmp_decoder_t decoder (tail_block_size, -1);
    fake_frame_admission_t admission;
    admission.allow = true;
    decoder.set_frame_admission_handler (&fake_frame_admission_t::reserve, NULL, &admission);
    zlink::msg_t held[3];
    size_t processed = 0;

    unsigned char *block = NULL;
    size_t size = 0;
    decoder.get_buffer (&block, &size);
    put_frame (block, tail_body_size, 1);
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (block, tail_frame_size, processed));
    take_message (decoder, &held[0]);

    unsigned char *read = NULL;
    decoder.get_buffer (&read, &size);
    TEST_ASSERT_EQUAL_PTR (block + tail_frame_size, read);
    put_frame (read, tail_body_size, 2);
    put_frame (read + tail_frame_size, tail_body_size, 3);

    admission.allow = false;
    TEST_ASSERT_EQUAL_INT (-1, decoder.decode (read, 2 * tail_frame_size, processed));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_UINT64 (zlink::zmp_header_size, processed);

    admission.allow = true;
    TEST_ASSERT_EQUAL_INT (0, decoder.retry_frame_admission ());
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (read + zlink::zmp_header_size,
                                              2 * tail_frame_size - zlink::zmp_header_size,
                                              processed));
    TEST_ASSERT_EQUAL_UINT64 (tail_body_size, processed);
    TEST_ASSERT_EQUAL_PTR (read + zlink::zmp_header_size, decoder.msg ()->data ());
    take_message (decoder, &held[1]);
    TEST_ASSERT_EQUAL_INT (1, decoder.decode (read + tail_frame_size, tail_frame_size, processed));
    take_message (decoder, &held[2]);

    //  The next read goes on behind all three.
    decoder.get_buffer (&read, &size);
    TEST_ASSERT_EQUAL_PTR (block + 3 * tail_frame_size, read);
    memset (read, 0xee, size);

    for (size_t i = 0; i != 3; ++i)
        check_body_and_close (&held[i], tail_body_size, static_cast<unsigned char> (i + 1));
}

//  The connection ends while a read into the rest of the block is armed and a
//  body is half received. The messages are closed afterwards, one of them on
//  another thread.
void test_messages_of_a_block_read_in_parts_outlive_the_decoder ()
{
    zlink::msg_t held[3];
    {
        zlink::zmp_decoder_t decoder (tail_block_size, -1);
        size_t processed = 0;
        unsigned char *read = NULL;
        size_t size = 0;
        for (size_t i = 0; i != 3; ++i) {
            decoder.get_buffer (&read, &size);
            put_frame (read, tail_body_size, static_cast<unsigned char> (i + 1));
            TEST_ASSERT_EQUAL_INT (1, decoder.decode (read, tail_frame_size, processed));
            take_message (decoder, &held[i]);
        }
        decoder.get_buffer (&read, &size);
        put_frame (read, tail_body_size, 4);
        TEST_ASSERT_EQUAL_INT (0, decoder.decode (read, tail_frame_size / 2, processed));
        decoder.get_buffer (&read, &size);
        TEST_ASSERT_EQUAL_PTR (held[2].size () + static_cast<unsigned char *> (held[2].data ())
                                 + tail_frame_size / 2,
                               read);
    }

    int close_rc = -1;
    std::thread closer ([&held, &close_rc] { close_rc = held[1].close (); });
    closer.join ();
    TEST_ASSERT_EQUAL_INT (0, close_rc);
    check_body_and_close (&held[0], tail_body_size, 1);
    check_body_and_close (&held[2], tail_body_size, 3);
}

void test_error_frame_requires_exact_reason_length ()
{
    const unsigned char data[] = {0x05, 0x01, 0x01, 'x', 0xff};
    for (size_t size = 2; size <= sizeof (data); ++size) {
        zlink::msg_t msg;
        TEST_ASSERT_EQUAL_INT (0, msg.init_size (size));
        memcpy (msg.data (), data, size);
        uint8_t code = 0;
        const char *reason = NULL;
        TEST_ASSERT_EQUAL_INT (-1, zlink::zmp_control::parse_error_frame (
          &msg, &code, &reason));
        TEST_ASSERT_EQUAL_INT (EPROTO, errno);
        if (size == 4) {
            TEST_ASSERT_EQUAL_UINT8 (1, code);
            TEST_ASSERT_NULL (reason);
        } else {
            TEST_ASSERT_EQUAL_UINT8 (0, code);
            TEST_ASSERT_NOT_NULL (reason);
        }
        TEST_ASSERT_EQUAL_INT (0, msg.close ());
    }
}

int main (void)
{
    UNITY_BEGIN ();
    RUN_TEST (test_unlimited_application_record_charge_limit_uses_wire_payload_max);
    RUN_TEST (test_error_frame_requires_exact_reason_length);

    zlink::initialize_network ();
    setup_test_environment ();

    RUN_TEST (test_invalid_magic);
    RUN_TEST (test_version_mismatch);
    RUN_TEST (test_flags_invalid);
    RUN_TEST (test_subscribe_cancel_invalid);
    RUN_TEST (test_body_too_large);
    RUN_TEST (test_zero_max_message_size_uses_unlimited_sentinel);
    RUN_TEST (test_multipart_aggregate_body_too_large_before_next_allocation);
    RUN_TEST (test_multipart_final_resets_aggregate_body_size);
    RUN_TEST (test_unknown_kind_is_rejected_before_admission);
    RUN_TEST (test_request_sequence_extension_can_be_fragmented);
    RUN_TEST (test_zero_request_sequence_is_rejected_before_admission);
    RUN_TEST (test_request_reply_kind_rejects_special_flags);
    RUN_TEST (test_request_reply_kind_is_rejected_mid_multipart);
    RUN_TEST (test_request_metadata_is_only_on_first_multipart_frame);
    RUN_TEST (test_special_frame_is_rejected_mid_multipart);
    RUN_TEST (test_request_admission_retry_preserves_header_state);
    RUN_TEST (test_admission_retry_terminal_failure_clears_backpressure_state);
    RUN_TEST (test_stream_end_rejects_incomplete_base_extension_and_payload);
    RUN_TEST (test_more_identity_allowed);
    RUN_TEST (test_payload_admission_precedes_body_allocation_and_can_retry);
    RUN_TEST (test_admission_retry_consumes_only_current_zero_copy_frame);
    RUN_TEST (test_protocol_control_bypasses_application_admission);
    RUN_TEST (test_protocol_control_bypasses_application_max_message_size);
    RUN_TEST (test_protocol_control_respects_internal_body_limit);
    RUN_TEST (test_synchronously_discarded_frame_releases_reservation_once);
    RUN_TEST (test_metadata_parse_valid);
    RUN_TEST (test_metadata_parse_invalid);
    RUN_TEST (test_metadata_add_basic_properties);
    RUN_TEST (test_metadata_lane_count_validation);
    RUN_TEST (test_transport_lane_count_owner_is_symmetric);
    RUN_TEST (test_shared_message_allocator_size_checks_overflow);
    RUN_TEST (test_shared_message_allocator_reuses_one_lifecycle_owned_spare);
    RUN_TEST (test_shared_message_allocator_rejects_mismatched_spare_capacity);
    RUN_TEST (test_large_payload_spare_preserves_live_input_and_cross_thread_close);
    RUN_TEST (test_large_payload_outlives_decoder_allocator);
    RUN_TEST (test_large_payload_admission_retry_preserves_transport_chunk);
    RUN_TEST (test_large_payload_close_races_allocator_shutdown);
    RUN_TEST (test_large_payload_allocation_overflow_returns_enomem);
    RUN_TEST (test_payload_spare_does_not_shorten_read_content_storage);
    RUN_TEST (test_shared_message_allocator_cross_thread_recycle_is_synchronized);
    RUN_TEST (test_shared_message_allocator_state_outlives_decoder_owner);
    RUN_TEST (test_shared_message_allocator_shutdown_races_final_close);
    RUN_TEST (test_reads_without_a_large_body_always_ask_for_the_maximum);
    RUN_TEST (test_large_bodies_are_read_directly_after_a_base_read);
    RUN_TEST (test_large_body_kept_by_its_block_is_completed_directly);
    RUN_TEST (test_read_size_does_not_change_while_input_is_left);
    RUN_TEST (test_read_size_grows_only_after_a_full_read_of_small_messages);
    RUN_TEST (test_short_tail_of_a_large_body_does_not_grow_the_read);
    RUN_TEST (test_alternating_sizes_keep_content_and_order);
    RUN_TEST (test_base_maximum_never_changes_the_read_size);
    RUN_TEST (test_large_body_refused_in_the_handshake_buffer_keeps_the_input);
    RUN_TEST (test_body_of_24576_keeps_the_maximum_read);
    RUN_TEST (test_body_just_below_a_quarter_of_the_maximum_keeps_the_maximum_read);
    RUN_TEST (test_body_of_a_quarter_of_the_maximum_uses_the_base_read);
    RUN_TEST (test_body_just_below_half_the_maximum_uses_the_base_read);
    RUN_TEST (test_body_of_half_the_maximum_uses_the_base_read);
    RUN_TEST (test_body_just_above_half_the_maximum_uses_the_base_read);
    RUN_TEST (test_body_of_the_maximum_uses_the_base_read);
    RUN_TEST (test_read_goes_on_behind_the_messages_its_block_holds);
    RUN_TEST (test_input_left_to_decode_is_read_on_in_place);
    RUN_TEST (test_input_left_by_a_read_that_filled_the_block_moves_to_a_new_block);
    RUN_TEST (test_input_left_that_leaves_no_room_for_another_read_moves_to_a_new_block);
    RUN_TEST (test_block_no_message_holds_is_read_from_its_start_again);
    RUN_TEST (test_read_goes_on_only_with_a_content_record_for_every_message_of_the_rest);
    RUN_TEST (test_frame_refused_in_the_rest_of_a_block_is_admitted_in_place);
    RUN_TEST (test_messages_of_a_block_read_in_parts_outlive_the_decoder);

    zlink::shutdown_network ();

    return UNITY_END ();
}
