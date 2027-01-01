/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <memory>
#include <string>

namespace zlink::samples::zoneworld
{
struct entry_token_t
{
};
using entry_id_t = std::shared_ptr<const entry_token_t>;

template <typename Residents>
void leave_if_current (Residents &residents, const std::string &id, const entry_id_t &entry)
{
    if (!entry)
        return;
    const auto found = residents.find (id);
    if (found != residents.end () && found->second.entry == entry)
        residents.erase (found);
}
}
