/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/actor_join_recovery_codec.hpp"
#include "service_wire_validator.generated.hpp"

namespace zlink::framework::runtime::protocol
{

bool write_join_relocation_record (const frozen_record_t &record,
                                   service_wire::pb::FrozenRecord &header,
                                   service_wire::pb::JoinRelocationSavedWorkPayload &payload);

// The stream validator has already checked the header and parsed the attachment.
void read_join_relocation_record (frozen_record_t &record,
                                  const service_wire::pb::FrozenRecord &header,
                                  const service_wire::pb::JoinRelocationSavedWorkPayload &payload);

} // namespace zlink::framework::runtime::protocol
