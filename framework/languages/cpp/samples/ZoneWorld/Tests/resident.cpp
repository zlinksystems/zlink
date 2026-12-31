/* SPDX-License-Identifier: Apache-2.0 */

#include "../Server/ZoneNode/resident.hpp"

#include <map>

using namespace zlink::samples::zoneworld;

int main ()
{
    struct resident_t
    {
        entry_id_t entry;
    };
    using roster_t = std::map<std::string, resident_t>;
    const auto old = std::make_shared<entry_token_t> ();
    const auto current = std::make_shared<entry_token_t> ();
    roster_t south{{"player", {old}}};
    roster_t node = south;
    node["player"] = {current};
    leave_if_current (south, "player", old);
    leave_if_current (node, "player", old);
    const auto active = node.find ("player");
    if (!south.empty () || active == node.end () || active->second.entry != current)
        return 1;

    south["player"] = {current};
    const auto returned = std::make_shared<entry_token_t> ();
    south["player"] = {returned};
    node["player"] = {returned};
    for (auto *roster : {&south, &node}) {
        leave_if_current (*roster, "player", current);
        leave_if_current (*roster, "player", {});
        leave_if_current (*roster, "missing", returned);
        const auto found = roster->find ("player");
        if (roster->size () != 1 || found == roster->end () || found->second.entry != returned)
            return 2;
        leave_if_current (*roster, "player", returned);
        leave_if_current (*roster, "player", returned);
        if (!roster->empty ())
            return 3;
    }
    node["pending"] = {};
    leave_if_current (node, "pending", {});
    return node.contains ("pending") ? 0 : 4;
}
