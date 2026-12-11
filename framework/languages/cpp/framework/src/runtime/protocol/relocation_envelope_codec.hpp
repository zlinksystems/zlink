/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace zlink::framework::runtime::protocol
{

struct relocation_envelope_application_state_t
{
    std::uint64_t participant_id = 0;
    bool has_state = false;
    std::vector<std::uint8_t> state;

    friend bool operator== (const relocation_envelope_application_state_t &,
                            const relocation_envelope_application_state_t &) = default;
};

struct relocation_envelope_saved_work_t
{
    std::uint64_t participant_id = 0;
    std::uint64_t order = 0;
    frozen_record_t record;

    friend bool operator== (const relocation_envelope_saved_work_t &,
                            const relocation_envelope_saved_work_t &) = default;
};

struct relocation_envelope_timer_t
{
    std::uint64_t participant_id = 0;
    std::string name;
    std::string handler_type;
    std::uint64_t period_milliseconds = 0;
    std::uint8_t overrun_policy = 0;
    std::uint64_t max_catch_up_ticks = 0;
    bool stop_on_unhandled_exception = false;
    std::uint64_t last_completed_delivery_index = 0;
    std::uint64_t last_completed_scheduled_index = 0;
    std::uint64_t next_scheduled_at_unix_milliseconds = 0;

    friend bool operator== (const relocation_envelope_timer_t &,
                            const relocation_envelope_timer_t &) = default;
};

struct relocation_envelope_pending_tick_t
{
    std::uint64_t participant_id = 0;
    std::uint64_t order = 0;
    std::string timer_name;
    std::uint64_t delivery_index = 0;
    std::uint64_t scheduled_index = 0;
    std::uint64_t scheduled_at_unix_milliseconds = 0;
    std::uint64_t skipped_ticks = 0;

    friend bool operator== (const relocation_envelope_pending_tick_t &,
                            const relocation_envelope_pending_tick_t &) = default;
};

struct relocation_envelope_session_binding_t
{
    std::uint64_t participant_id = 0;
    std::vector<std::uint8_t> session_owner_node_rid;
    std::uint64_t session_owner_node_generation = 0;
    std::string session_owner_id;
    std::uint64_t session_owner_lease_generation = 0;
    std::vector<std::uint8_t> session_rid;
    std::uint64_t binding_generation = 0;
    friend bool operator== (const relocation_envelope_session_binding_t &,
                            const relocation_envelope_session_binding_t &) = default;
};

struct relocation_envelope_t
{
    relocation_id_t relocation;
    /* object.stable_type is on the wire only for instanceSpot (kind 3);
     * actor/userSpot object identities carry id + generations only.  For
     * kind 3 the stream has no owner generation; decode reports 1. */
    relocation_object_t object;
    std::int64_t application_version = 1;
    std::vector<relocation_envelope_application_state_t> application_states;
    std::vector<relocation_envelope_saved_work_t> saved_work;
    std::vector<relocation_envelope_timer_t> timer_registrations;
    std::vector<relocation_envelope_pending_tick_t> pending_timer_ticks;
    std::vector<relocation_envelope_session_binding_t> session_bindings;

    friend bool operator== (const relocation_envelope_t &, const relocation_envelope_t &) = default;
};

/* Both throw service_wire_error_t on any contract violation. Encoding
 * revalidates the same invariants decoding enforces, so an encoded stream
 * is always decodable and byte-identical on re-encode. */
std::vector<std::uint8_t> encode_relocation_envelope (const relocation_envelope_t &envelope);
relocation_envelope_t decode_relocation_envelope (std::span<const std::uint8_t> bytes);
std::string frozen_service_record_checksum_bytes (const frozen_record_t &record);

// Records become visible to the relocation owner only after manifest validation.
class relocation_stream_reader_t
{
  public:
    relocation_stream_reader_t (std::uint64_t length, std::uint32_t crc);
    relocation_stream_reader_t (relocation_stream_reader_t &&) noexcept;
    relocation_stream_reader_t &operator= (relocation_stream_reader_t &&) noexcept;
    ~relocation_stream_reader_t ();

    void push (std::span<const std::uint8_t> chunk);
    relocation_envelope_t finish ();

  private:
    struct state_t;
    std::unique_ptr<state_t> _state;
};

} // namespace zlink::framework::runtime::protocol
