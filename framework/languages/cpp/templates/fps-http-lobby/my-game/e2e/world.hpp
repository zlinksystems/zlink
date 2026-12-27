#pragma once
#include "process.hpp"
#include <random>
#include <iostream>
#include <cstdlib>
#include <optional>
#include <syncstream>

namespace MyGame::E2E
{
inline std::string unique_id ()
{
    std::ostringstream out;
    out << std::hex << std::chrono::system_clock::now ().time_since_epoch ().count ()
        << std::random_device{}();
    return out.str ();
}
class World
{
    std::optional<int> test_room_capacity_;
    struct Node
    {
        std::unique_ptr<Process> process;
        bool stopped = false;
        std::string name;
        std::string container;
    };
    std::filesystem::path root_, bin_, logs_;
    std::string project_, etcd_;
    std::string docker_project_;
    std::vector<std::string> containers_;
    static std::string environment (const char *name)
    {
        const auto *value = std::getenv (name);
        return value ? value : "";
    }
    std::vector<std::unique_ptr<Node>> nodes_;
    std::map<std::string, Node *> matches_;
    Node *lobby_{};
    std::string session_endpoint_, lobby_endpoint_;
    bool compose_started_ = false;
    int command_index_ = 0;
    std::vector<std::string> compose (std::initializer_list<std::string> arguments) const
    {
        std::vector<std::string> result{"docker",         "compose",
                                        "--project-name", project_,
                                        "--file",         (root_ / "docker-compose.yml").string ()};
        result.insert (result.end (), arguments);
        return result;
    }
    std::string run_command (const std::vector<std::string> &arguments)
    {
        const auto name = "command-" + std::to_string (++command_index_);
        Process process (arguments, logs_ / (name + ".out.log"), logs_ / (name + ".err.log"));
        require (process.wait_exit (Limits::startup) == 0,
                 "Command failed: " + arguments.front () + "; log " + name);
        return process.output ();
    }
    std::pair<Node *, nlohmann::json>
    start_node (const std::string &name, const std::string &role, bool bootstrap = true)
    {
        auto config = read_json (root_ / "server/config" / (name + ".json"));
        config["EtcdEndpoint"] = etcd_;
        config["LocationNamespace"] = "zlink";
        config["MeshEndpoint"] = "tcp://127.0.0.1:0";
        if (role == "match" && test_room_capacity_)
            config["RoomCapacity"] = *test_room_capacity_;
        if (role == "lobby") {
            config["HttpEndpoint"] = "http://127.0.0.1:0";
            config["SessionEndpoint"] = session_endpoint_;
        }
        const auto suffix = name + (bootstrap ? "" : "-replacement");
        const auto config_path = logs_ / (suffix + ".json");
        {
            std::ofstream output (config_path);
            output << config.dump (2);
            require (static_cast<bool> (output), "Config write failed");
        }
        std::osyncstream (std::cout) << "[" << suffix << "] Starting" << std::endl;
        auto node = std::make_unique<Node> ();
        node->name = suffix;
        auto executable = bin_ / ("my-game-" + role);
#ifdef _WIN32
        executable += ".exe";
#endif
        std::vector<std::string> arguments{executable.string (), config_path.string ()};
        if (!docker_project_.empty ()) {
            const auto container =
              docker_project_ + "-" + logs_.filename ().string () + "-" + suffix;
            constexpr auto container_config = "/app/node.json";
            const auto image = environment ("MY_GAME_NODE_IMAGE");
            const auto runner = environment ("MY_GAME_RUNNER_CONTAINER");
            require (!image.empty () && !runner.empty (), "Missing Docker runner settings");
            run_command ({"docker", "create", "-i", "--name", container, "--label",
                          "my-game.e2e=" + docker_project_, "--env", "ZLINK_CPP_HOST_STOP_TRACE=1",
                          "--network", "container:" + runner, image, "/app/bin/my-game-" + role,
                          container_config});
            containers_.push_back (container);
            node->container = container;
            run_command (
              {"docker", "cp", config_path.string (), container + ":" + container_config});
            arguments = {"docker", "start", "-a", "-i", container};
        }
        node->process = std::make_unique<Process> (arguments, logs_ / (suffix + ".out.log"),
                                                   logs_ / (suffix + ".err.log"), suffix);
        node->process->trace ("node.started", node->container);
        auto *result = node.get ();
        nodes_.push_back (std::move (node));
        const auto line = result->process->wait_line (Control::ready);
        const auto ready =
          nlohmann::json::parse (line.substr (std::string (Control::ready).size ()));
        require (ready.at ("id") == config.at ("Id"), "Node readiness ID mismatch");
        const auto mesh = ready.at ("meshEndpoint").get<std::string> ();
        require (!mesh.empty () && !mesh.ends_with (":0"),
                 "Framework did not publish the bound mesh endpoint");
        if (config.contains ("StreamEndpoint") && config.at ("StreamEndpoint").is_string ()) {
            const auto stream = ready.at ("streamEndpoint").get<std::string> ();
            require (stream.starts_with ("ws://") && !stream.ends_with (":0"),
                     "Framework did not publish a bound WebSocket STREAM endpoint: " + stream);
        }
        std::osyncstream (std::cout) << "[" << result->name << "] Ready" << std::endl;
        return {result, ready};
    }
    void inspect_failed_stop (const Node &node)
    {
        if (node.container.empty ())
            return;
        const auto path = logs_ / (node.name + ".docker-inspect");
        try {
            Process process ({"docker", "inspect", node.container}, path.string () + ".json",
                             path.string () + ".err.log");
            node.process->trace ("docker.inspect.exit",
                                 std::to_string (process.wait_exit (std::chrono::seconds (3))));
        }
        catch (const std::exception &error) {
            node.process->trace ("docker.inspect.failed", error.what ());
        }
    }

    void stop_node (Node &node)
    {
        if (node.stopped)
            return;
        std::osyncstream (std::cout) << "[" << node.name << "] Stopping" << std::endl;
        node.process->trace ("stop_node.begin");
        try {
            node.process->command (Control::shutdown);
            node.process->trace ("stop_node.command_written");
            node.process->wait_line (Control::stopped, Limits::shutdown);
            require (node.process->wait_exit () == 0, "Node shutdown exit failed");
        }
        catch (const std::exception &error) {
            node.process->trace ("stop_node.failed", error.what ());
            inspect_failed_stop (node);
            throw;
        }
        node.process->trace ("stop_node.done");
        node.stopped = true;
        std::osyncstream (std::cout) << "[" << node.name << "] Stopped" << std::endl;
    }

  public:
    World (std::filesystem::path root,
           std::filesystem::path bin,
           std::optional<int> test_capacity = std::nullopt) :
        test_room_capacity_ (test_capacity),
        root_ (std::filesystem::canonical (root)),
        bin_ (std::filesystem::canonical (bin)),
        project_ ("my-game-" + unique_id ()),
        docker_project_ (environment ("MY_GAME_DOCKER_PROJECT"))
    {
        logs_ = root_ / ".logs" / ("run-" + project_);
        std::filesystem::create_directories (logs_);
        std::cout << "Logs: " << logs_.string () << std::endl;
    }
    std::string start (const nlohmann::json *attached = nullptr)
    {
        if (attached) {
            lobby_endpoint_ = nonempty (*attached, "lobbyEndpoint");
            return nonempty (*attached, "sessionEndpoint");
        }
        if (docker_project_.empty ()) {
            compose_started_ = true;
            run_command (compose ({"up", "--detach", "--wait", "location"}));
            auto endpoint = run_command (compose ({"port", "location", "2379"}));
            endpoint.erase (endpoint.find_last_not_of ("\r\n ") + 1);
            require (endpoint.starts_with ("127.0.0.1:") && !endpoint.ends_with (":0"),
                     "Location server endpoint missing");
            etcd_ = "http://" + endpoint;
        } else {
            etcd_ = "http://location:2379";
        }
        matches_["matchA"] = start_node ("match-a", "match").first;
        matches_["matchB"] = start_node ("match-b", "match").first;
        const auto ready = start_node ("session", "session").second;
        const auto stream = ready.at ("streamEndpoint").get<std::string> ();
        session_endpoint_ = stream;
        const auto lobby = start_node ("lobby", "lobby");
        lobby_ = lobby.first;
        lobby_endpoint_ = lobby.second.at ("httpEndpoint").get<std::string> ();
        return stream;
    }
    std::filesystem::path client_log (std::size_t index) const
    {
        return logs_ / ("client-" + std::to_string (index) + ".jsonl");
    }
    const std::string &lobby_endpoint () const { return lobby_endpoint_; }
    void restart_lobby ()
    {
        require (lobby_ != nullptr, "Lobby is not running");
        stop_node (*lobby_);
        const auto lobby = start_node ("lobby", "lobby", false);
        lobby_ = lobby.first;
        lobby_endpoint_ = lobby.second.at ("httpEndpoint").get<std::string> ();
    }
    Process &match_node (const std::string &id) { return *matches_.at (id)->process; }
    void replace_match (const std::string &id)
    {
        auto &node = matches_.at (id);
        stop_node (*node);
        node = start_node (id == "matchA" ? "match-a" : "match-b", "match", false).first;
    }
    nlohmann::json start_server ()
    {
        nlohmann::json endpoints{{"sessionEndpoint", start ()}};
        endpoints["lobbyEndpoint"] = lobby_endpoint ();
        return endpoints;
    }
    std::string client_addresses (const nlohmann::json &state) const
    {
        return nonempty (state, "sessionEndpoint") + "; matchmaking " + lobby_endpoint ();
    }
    const std::filesystem::path &logs () const { return logs_; }
    void close ()
    {
        std::vector<std::string> failures;
        for (auto node = nodes_.rbegin (); node != nodes_.rend (); ++node) {
            try {
                stop_node (**node);
            }
            catch (const std::exception &error) {
                failures.push_back (error.what ());
                (*node)->process->terminate ();
            }
        }
        nodes_.clear ();
        for (const auto &container : containers_) {
            try {
                run_command ({"docker", "rm", "-f", container});
            }
            catch (const std::exception &error) {
                failures.push_back (error.what ());
            }
        }
        containers_.clear ();
        if (compose_started_) {
            try {
                run_command (compose ({"logs", "--no-color"}));
            }
            catch (const std::exception &error) {
                failures.push_back (error.what ());
            }
            try {
                run_command (compose ({"down", "--volumes", "--remove-orphans"}));
                compose_started_ = false;
            }
            catch (const std::exception &error) {
                failures.push_back (error.what ());
            }
        }
        for (const auto &failure : failures)
            std::cerr << "Cleanup failed: " << failure << std::endl;
        require (failures.empty (), "Run cleanup failed");
    }
};
}
