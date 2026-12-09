/* SPDX-License-Identifier: LicenseRef-zlink-License-1.0 */
#pragma once

// #4350 experiment only. This opt-in and its callers stay on this branch.
#if defined(ZLINK_CPP_ABLATION_LADDER)
#include <cstdlib>
#include <stdexcept>
namespace zlink::framework::detail::ablation
{
// Restoration order: permit, envelope, service framing, typed codec,
// owner queue/worker, activation/scope, registry/completion/deadline.
// L1 restores the application job queue permit to L0.
// L2 additionally encodes and decodes the envelope header once per message.
// L3 additionally frames the envelope header and body as a service-wire multipart message.
// L4 restores the default typed JSON payload codec.
// L5 restores the owner mailbox, worker dispatch and source submission turn.
// L6 restores per-dispatch handler activation and scope.
// L7 restores source operation registration, deadline and completion dispatch.
inline int level ()
{
    static const int value = [] {
        const auto *input = std::getenv ("ZLINK_CPP_LADDER_LEVEL");
        const int parsed = input ? std::atoi (input) : 8;
        if (parsed != 0 && parsed != 1 && parsed != 2 && parsed != 3 && parsed != 4 && parsed != 5 && parsed != 6 && parsed != 7 && parsed != 8)
            throw std::invalid_argument ("this step implements only L0 (0), L1 (1), L2 (2), L3 (3), L4 (4), L5 (5), L6 (6), L7 (7) and main (8)");
        return parsed;
    } ();
    return value;
}
}
#endif
