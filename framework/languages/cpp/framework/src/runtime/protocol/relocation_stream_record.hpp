/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"
#include "service_wire_validator.generated.hpp"

namespace zlink::framework::runtime::protocol
{

void write_relocation_object (const relocation_object_t &,
                              service_wire::pb::RelocationObjectIdentity &);
relocation_object_t read_relocation_object (const service_wire::pb::RelocationObjectIdentity &);

std::vector<std::uint8_t>
write_frozen_service_record (const frozen_record_t &, service_wire::pb::FrozenRecord &);
frozen_record_t read_frozen_service_record (
  const service_wire::pb::FrozenRecord &, std::span<const std::uint8_t>,
  const service_wire::pb::JoinRelocationSavedWorkPayload *attachment = nullptr,
  const zlink::message_t *payload_frame = nullptr);

} // namespace zlink::framework::runtime::protocol
