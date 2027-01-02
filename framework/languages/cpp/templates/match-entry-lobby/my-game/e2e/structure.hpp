#pragma once
#include "server/shared/config.hpp"
#include <set>
#include <tuple>
#include <array>
#include <map>
#include <algorithm>

namespace MyGame::E2E
{
enum class Scenario
{
    hit,
    wall,
    input,
    reconnect,
    update
};
struct ScenarioDefinition
{
    Scenario id;
    const char *name;
};
inline constexpr std::array scenario_order{ScenarioDefinition{Scenario::hit, "hit"},
                                           ScenarioDefinition{Scenario::wall, "wall"},
                                           ScenarioDefinition{Scenario::input, "input"},
                                           ScenarioDefinition{Scenario::reconnect, "reconnect"},
                                           ScenarioDefinition{Scenario::update, "update"}};
inline std::vector<std::string> scenario_names ()
{
    std::vector<std::string> result;
    for (const auto &scenario : scenario_order)
        result.emplace_back (scenario.name);
    return result;
}
inline void require (bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error (message);
}
inline std::string nonempty (const nlohmann::json &j, const char *field)
{
    const auto value = j.at (field).get<std::string> ();
    require (!value.empty (), std::string ("Empty ") + field);
    return value;
}
inline void check_structure (const std::filesystem::path &root)
{
    const auto j = read_json (root / "zlink.structure.json");
    require (j.at ("version") == 1, "Unknown structure version");
    (void) nonempty (j, "id");
    (void) nonempty (j, "name");
    require (nonempty (j, "language") == "cpp", "Expected C++ structure");
    const auto &run = j.at ("run");
    require (run.at ("scenarios").get<std::vector<std::string>> () == scenario_names (),
             "Scenario order mismatch");
    const auto &commands = run.at ("commands");
    require (commands.at ("sh").at (0) == "./run-server.sh"
               && commands.at ("powershell").at (0) == ".\\run-server.cmd",
             "Run commands must start with run-server");
    for (const auto &command : commands.at ("powershell"))
        require (command.get<std::string> ().starts_with (".\\run-server.cmd")
                   || command.get<std::string> ().starts_with (".\\run-e2e.cmd"),
                 "Windows run commands must use the CMD wrappers");
    for (const auto *script : {"run-server.sh", "run-server.ps1", "run-server.cmd", "run-e2e.sh",
                               "run-e2e.ps1", "run-e2e.cmd"})
        require (std::filesystem::is_regular_file (root / script),
                 std::string ("Missing run script: ") + script);

    require (commands.is_object () && commands.size () == 2 && commands.contains ("sh")
               && commands.contains ("powershell"),
             "Invalid run commands");
    for (const auto *shell : {"sh", "powershell"}) {
        require (commands.at (shell).is_array () && !commands.at (shell).empty (),
                 "Empty command list");
        for (const auto &command : commands.at (shell))
            require (command.is_string () && !command.get<std::string> ().empty (),
                     "Empty command");
    }
    std::set<std::string> spot_ids, logical_ids;
    std::map<std::string, std::string> roles;
    require (j.at ("nodes").is_array () && j.at ("spots").is_array ()
               && j.at ("channels").is_array () && j.at ("edges").is_array (),
             "Structure collections must be arrays");
    for (const auto &node : j.at ("nodes")) {
        const auto id = nonempty (node, "id"), role = nonempty (node, "role");
        (void) nonempty (node, "title");
        require (roles.emplace (id, role).second, "Duplicate node ID");
        require (node.at ("config").is_null (), "Layouts use environment variables");
    }
    require (roles.at ("players") == "external" && roles.at ("server") == "single",
             "Missing single server");
    std::set<std::string> bootstrap_owners, entry_owners;
    bool has_room = false;
    for (const auto &spot : j.at ("spots")) {
        require (spot_ids.insert (nonempty (spot, "id")).second, "Duplicate composition Spot ID");
        const auto owner = nonempty (spot, "owner"), kind = nonempty (spot, "kind");
        require (roles.contains (owner), "Unknown Spot owner");
        if (kind == "entry") {
            require (entry_owners.insert (owner).second, "Duplicate Entry owner");
            require (spot.at ("type").is_null () && !spot.contains ("logicalId")
                       && !spot.contains ("dynamic"),
                     "Entry Spot cannot declare type or logical ID");
            require (roles.at (owner) == "single", "Entry owner must register Entry");
            continue;
        }
        require (kind == "user", "Unknown application Spot kind");
        const auto type = nonempty (spot, "type");
        require (type == Names::room || type == Names::matchmaking, "Unknown stable type");
        require (roles.at (owner) == "single", "Spot owner must register match types");
        if (spot.contains ("dynamic"))
            require (spot.at ("dynamic").is_boolean (), "Dynamic must be boolean");
        if (spot.value ("dynamic", false)) {
            require (!spot.contains ("logicalId") && type == Names::room, "Invalid dynamic Spot");
            has_room = true;
        } else {
            const auto id = nonempty (spot, "logicalId");
            require (logical_ids.insert (id).second, "Duplicate logical Spot ID");
            require (type == Names::matchmaking && id == Names::matchmaking_id,
                     "Unknown fixed Spot");
            bootstrap_owners.insert (owner);
        }
    }
    require (has_room, "Missing dynamic Room family");
    require (!bootstrap_owners.empty (), "Missing fixed Matchmaking Spot");
    require (entry_owners.contains ("server"), "Missing Entry Spot");
    std::set<std::tuple<std::string, std::string, std::string, std::string>> edges;
    for (const auto &edge : j.at ("edges")) {
        const auto from = nonempty (edge, "from"), to = nonempty (edge, "to"),
                   label = nonempty (edge, "label");
        require (roles.contains (from) && roles.contains (to), "Unknown edge endpoint");
        const auto semantic = edge.contains ("semantic") ? nonempty (edge, "semantic") : "";
        edges.emplace (from, to, label, semantic);
    }
    require (edges.contains ({"players", "server", "STREAM", ""}), "Missing STREAM edge");
}
}
