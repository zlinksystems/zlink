#pragma once
#include "read_json.hpp"
#include <algorithm>
#include <array>
#include <map>
#include <set>

namespace MyGame::E2E
{
enum class Scenario
{
    connect
};
struct ScenarioDefinition
{
    Scenario id;
    const char *name;
};
// Add application scenarios here and in zlink.structure.json together.
inline constexpr std::array scenario_order{ScenarioDefinition{Scenario::connect, "connect"}};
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
    std::set<std::string> nodes;
    std::map<std::string, std::string> roles;
    require (j.at ("nodes").is_array () && j.at ("spots").is_array ()
               && j.at ("channels").is_array () && j.at ("edges").is_array (),
             "Structure collections must be arrays");
    std::size_t applications = 0;
    for (const auto &node : j.at ("nodes")) {
        const auto id = nonempty (node, "id"), role = nonempty (node, "role");
        roles[id] = role;
        (void) nonempty (node, "title");
        require (nodes.insert (id).second, "Duplicate node ID");
        require (node.at ("config").is_null (), "Starter nodes have no configuration file");
        require (role == "external" || role == "single", "Unknown starter role");
        if (role == "single")
            ++applications;
    }
    require (applications == 1 && roles.at ("server") == "single", "Expected one server");
    require (j.at ("channels").empty (), "No application channels are registered");
    require (j.at ("spots").empty (), "No application Spots are registered");
    for (const auto &edge : j.at ("edges")) {
        require (nodes.contains (nonempty (edge, "from")) && nodes.contains (nonempty (edge, "to")),
                 "Unknown edge endpoint");
        (void) nonempty (edge, "label");
    }
}
}
