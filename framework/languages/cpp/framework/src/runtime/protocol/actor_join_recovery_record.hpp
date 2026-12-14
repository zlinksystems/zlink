/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/actor_join_recovery_codec.hpp"
#include "service-wire-v1.pb.h"

namespace zlink::framework::runtime::protocol
{

struct actor_join_recovery_record_t
{
    service::v1::FrozenRecord header;
    service::v1::JoinRelocationSavedWorkPayload payload;

    friend bool operator== (const actor_join_recovery_record_t &,
                            const actor_join_recovery_record_t &);
};

actor_join_recovery_record_t
make_actor_join_recovery_record (const relocation_id_t &relocation,
                                 const relocation_id_t &handoff,
                                 const wire_operation_id_t &operation,
                                 bool completion_requested,
                                 const request_source_fence_t &source,
                                 const relocation_coordinator_fence_t &coordinator);

bool write_join_relocation_record (const frozen_record_t &record,
                                   service::v1::FrozenRecord &header,
                                   service::v1::JoinRelocationSavedWorkPayload &payload);

// The stream validator has already checked the header and parsed the attachment.
void read_join_relocation_record (frozen_record_t &record,
                                  const service::v1::FrozenRecord &header,
                                  const service::v1::JoinRelocationSavedWorkPayload &payload);

} // namespace zlink::framework::runtime::protocol
