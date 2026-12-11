/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

/* Relocation direct-transfer payload chunking and reassembly.
 *
 * The captured relocation payload is held only in source memory and travels
 * to the target as ordered relocationState(52) chunks on the mesh
 * connection.  This module owns the two sides of that transfer:
 *
 * - the source chunk plan: how one encoded payload maps onto a manifest
 *   (total length, chunk count, CRC-32C) and onto individual wire chunks;
 * - the target assembly: incremental stream validation bound to one exact
 *   relocation identity, with a final manifest CRC-32C comparison.
 *   Restore receives staged records only after the last chunk validates.
 */

#include "runtime/protocol/relocation_envelope_codec.hpp"
#include <zlink/framework/detail/crc32c.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <utility>
#include <span>
#include <vector>

namespace zlink::framework::runtime::stateful
{

struct relocation_payload_manifest_t
{
    std::uint64_t total_length = 0;
    std::uint32_t chunk_count = 0;
    std::uint32_t checksum_crc32c = 0;

    friend bool operator== (const relocation_payload_manifest_t &,
                            const relocation_payload_manifest_t &) = default;
};

/* Incremental CRC-32C (Castagnoli) matching
 * protocol::relocation_checksum_crc32c.  Used for the cutover boundary
 * checksum, which covers the concatenated canonical bytes of the
 * pre-boundary relay batch as the records stream in. */
using relocation_crc32c_accumulator_t = zlink::framework::detail::crc32c_accumulator_t;
inline constexpr std::uint64_t first_target_attempt_generation = 1;

class relocation_boundary_checksum_t
{
  public:
    void add (const protocol::relocation_data_t &record)
    {
        const auto bytes = protocol::frozen_service_record_checksum_bytes (record.record);
        _accumulator.update (std::as_bytes (std::span (bytes)));
    }

    void add (std::span<const std::uint8_t> frozen_record) { _accumulator.update (frozen_record); }

    std::uint32_t value () const noexcept { return _accumulator.value (); }

  private:
    relocation_crc32c_accumulator_t _accumulator;
};

template <class Records, class Project = std::identity>
std::uint32_t compute_relocation_boundary_checksum (const Records &records, Project project = {})
{
    relocation_boundary_checksum_t checksum;
    for (const auto &record : records) {
        checksum.add (project (record));
    }
    return checksum.value ();
}

/* The number of chunks one payload occupies under the effective chunk
 * limit.  An empty payload still occupies zero chunks; the manifest then
 * declares length zero and count zero. */
inline std::uint32_t relocation_chunk_count (std::uint64_t total_length,
                                             std::uint64_t chunk_limit) noexcept
{
    if (total_length == 0 || chunk_limit == 0)
        return 0;
    return static_cast<std::uint32_t> ((total_length + chunk_limit - 1) / chunk_limit);
}

inline relocation_payload_manifest_t plan_relocation_payload (std::span<const std::uint8_t> payload,
                                                              std::uint64_t chunk_limit)
{
    relocation_payload_manifest_t manifest;
    manifest.total_length = payload.size ();
    manifest.chunk_count = relocation_chunk_count (payload.size (), chunk_limit);
    manifest.checksum_crc32c = protocol::relocation_checksum_crc32c (payload);
    return manifest;
}

/* One chunk of the payload as a relocationState wire record.  The chunk
 * bytes are copied out of the retained source payload; the identity fields
 * bind the chunk to exactly one relocation attempt. */
inline protocol::relocation_state_t
make_relocation_state_chunk (const protocol::relocation_id_t &relocation,
                             std::uint64_t target_attempt_generation,
                             const protocol::relocation_coordinator_fence_t &coordinator,
                             const protocol::relocation_object_t &object,
                             std::span<const std::uint8_t> payload,
                             std::uint32_t chunk_ordinal,
                             std::uint64_t chunk_limit)
{
    protocol::relocation_state_t chunk;
    chunk.relocation = relocation;
    chunk.target_attempt_generation = target_attempt_generation;
    chunk.coordinator = coordinator;
    chunk.sender_role = protocol::relocation_role_t::source;
    chunk.object = object;
    chunk.chunk_ordinal = chunk_ordinal;
    const auto offset = static_cast<std::uint64_t> (chunk_ordinal) * chunk_limit;
    const auto remaining = payload.size () - offset;
    const auto length = remaining < chunk_limit ? remaining : chunk_limit;
    chunk.chunk_data.assign (payload.begin () + static_cast<std::ptrdiff_t> (offset),
                             payload.begin () + static_cast<std::ptrdiff_t> (offset + length));
    return chunk;
}

enum class relocation_assembly_result_t
{
    /* The chunk was copied into the assembly and more chunks remain. */
    accepted,
    /* The chunk completed the payload and the manifest CRC-32C matched. */
    completed,
    /* The chunk does not carry this assembly's exact identity; the
     * contract discards it without touching the assembly. */
    ignored,
    /* The chunk carries the exact identity but violates the declared
     * manifest (out-of-order ordinal, overrunning length, or a final
     * CRC-32C mismatch).  This is an explicit failure: the partially
     * assembled payload is discarded and never restored. */
    conflict
};

/* Ordered reassembly of one relocation payload.  Bound to a single exact
 * identity (RelocationId + targetAttemptGeneration + coordinator fence +
 * object) and one declared manifest. The generated reader consumes each
 * chunk before the caller releases its transport ownership. */
class relocation_state_assembly_t
{
  public:
    relocation_state_assembly_t (protocol::relocation_id_t relocation,
                                 std::uint64_t target_attempt_generation,
                                 protocol::relocation_coordinator_fence_t coordinator,
                                 protocol::relocation_object_t object,
                                 relocation_payload_manifest_t manifest) :
        _relocation (relocation),
        _target_attempt_generation (target_attempt_generation),
        _coordinator (std::move (coordinator)),
        _object (std::move (object)),
        _manifest (manifest),
        _reader (std::in_place, manifest.total_length, manifest.checksum_crc32c)
    {
    }

    bool complete () const noexcept { return _envelope.has_value (); }

    bool failed () const noexcept { return !_reader && !_envelope; }

    const relocation_payload_manifest_t &manifest () const noexcept { return _manifest; }

    relocation_assembly_result_t accept (const protocol::relocation_state_t &chunk)
    {
        /* Exact identity is RelocationId + targetAttemptGeneration +
         * coordinator fence; a chunk with a different identity is discarded
         * without touching this assembly. */
        if (chunk.relocation != _relocation
            || chunk.target_attempt_generation != _target_attempt_generation
            || chunk.coordinator != _coordinator)
            return relocation_assembly_result_t::ignored;
        if (!_reader || chunk.chunk_ordinal != _next_ordinal) {
            _reader.reset ();
            _envelope.reset ();
            return relocation_assembly_result_t::conflict;
        }
        try {
            _reader->push (chunk.chunk_data);
            ++_next_ordinal;
            if (_next_ordinal != _manifest.chunk_count)
                return relocation_assembly_result_t::accepted;
            _envelope = _reader->finish ();
            _reader.reset ();
            return relocation_assembly_result_t::completed;
        }
        catch (const protocol::service_wire_error_t &) {
            _reader.reset ();
            return relocation_assembly_result_t::conflict;
        }
    }

    std::optional<protocol::relocation_envelope_t> take_envelope () noexcept
    {
        return std::exchange (_envelope, std::nullopt);
    }

  private:
    protocol::relocation_id_t _relocation;
    std::uint64_t _target_attempt_generation = 0;
    protocol::relocation_coordinator_fence_t _coordinator;
    protocol::relocation_object_t _object;
    relocation_payload_manifest_t _manifest;
    std::optional<protocol::relocation_stream_reader_t> _reader;
    std::optional<protocol::relocation_envelope_t> _envelope;
    std::uint32_t _next_ordinal = 0;
};

} // namespace zlink::framework::runtime::stateful
