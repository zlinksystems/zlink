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
    bool multi_;
    std::optional<int> test_room_capacity_;
    struct Node
    {
        std::unique_ptr<Process> process;
        bool stopped = false;
        std::string name;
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
    std::map<std::string, Node *> active_;
    std::map<std::string, std::string> definitions_;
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
    std::pair<Node *, nlohmann::json> start_node (const std::string &name, bool replacement = false)
    {
        const auto &role = definitions_.at (name);
        const bool bootstrap = !replacement && name != "matchB" && role != "session";
        const int capacity =
          role == "match" ? test_room_capacity_.value_or (2147483647) : 2147483647;
        const auto suffix = name + (replacement ? "-replacement" : "");
        const auto bind = environment ("STREAM_BIND");
        const std::map<std::string, std::string> settings{
          {"NODE_ID", name},
          {"HOST_IP", "127.0.0.1"},
          {"MESH_PORT", "0"},
          {"ETCD_ENDPOINT", etcd_},
          {"STREAM_BIND", test_room_capacity_ ? "ws://127.0.0.1:0"
                          : bind.empty ()     ? "ws://0.0.0.0:7000"
                                              : bind},
          {"BOOTSTRAP_MATCHMAKING", bootstrap ? "true" : "false"},
          {"ROOM_CAPACITY", std::to_string (capacity)}};
        std::osyncstream (std::cout) << "[" << suffix << "] Starting" << std::endl;
        auto node = std::make_unique<Node> ();
        node->name = suffix;
        auto executable = bin_ / "my-game-server";
#ifdef _WIN32
        executable += ".exe";
#endif
        std::vector<std::string> arguments{executable.string ()};
        if (role != "single")
            arguments.push_back (role);
        if (!docker_project_.empty ()) {
            const auto container =
              docker_project_ + "-" + logs_.filename ().string () + "-" + suffix;
            const auto image = environment ("MY_GAME_NODE_IMAGE");
            const auto runner = environment ("MY_GAME_RUNNER_CONTAINER");
            require (!image.empty () && !runner.empty (), "Missing Docker runner settings");
            std::vector<std::string> create{"docker",
                                            "create",
                                            "-i",
                                            "--name",
                                            container,
                                            "--label",
                                            "my-game.e2e=" + docker_project_,
                                            "--network",
                                            "container:" + runner};
            for (const auto &[key, value] : settings)
                create.insert (create.end (), {"--env", key + "=" + value});
            create.insert (create.end (), {image, "/app/bin/my-game-server"});
            if (role != "single")
                create.push_back (role);
            run_command (create);
            containers_.push_back (container);
            arguments = {"docker", "start", "-a", "-i", container};
        } else {
            for (const auto &[key, value] : settings) {
#ifdef _WIN32
                require (_putenv_s (key.c_str (), value.c_str ()) == 0, "Cannot set " + key);
#else
                require (setenv (key.c_str (), value.c_str (), 1) == 0, "Cannot set " + key);
#endif
            }
        }
        node->process = std::make_unique<Process> (arguments, logs_ / (suffix + ".out.log"),
                                                   logs_ / (suffix + ".err.log"), suffix);
        auto *result = node.get ();
        nodes_.push_back (std::move (node));
        active_[name] = result;
        const auto line = result->process->wait_line (Control::ready);
        const auto ready =
          nlohmann::json::parse (line.substr (std::string (Control::ready).size ()));
        require (ready.at ("id") == name, "Node readiness ID mismatch");
        const auto mesh = ready.at ("meshEndpoint").get<std::string> ();
        require (!mesh.empty () && !mesh.ends_with (":0"),
                 "Framework did not publish the bound mesh endpoint");
        if (role != "match") {
            const auto stream = ready.at ("streamEndpoint").get<std::string> ();
            require (stream.starts_with ("ws://") && !stream.ends_with (":0"),
                     "Framework did not publish a bound WebSocket STREAM endpoint: " + stream);
        }
        std::osyncstream (std::cout) << "[" << result->name << "] Ready" << std::endl;
        return {result, ready};
    }
    static void stop_node (Node &node)
    {
        if (node.stopped)
            return;
        std::osyncstream (std::cout) << "[" << node.name << "] Stopping" << std::endl;
        node.process->command (Control::shutdown);
        node.process->wait_line (Control::stopped, Limits::shutdown);
        require (node.process->wait_exit () == 0, "Node shutdown exit failed");
        node.stopped = true;
        std::osyncstream (std::cout) << "[" << node.name << "] Stopped" << std::endl;
    }

  public:
    World (std::filesystem::path root,
           std::filesystem::path bin,
           bool multi = false,
           std::optional<int> test_capacity = std::nullopt) :
        multi_ (multi),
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
    std::filesystem::path client_log (std::size_t index) const
    {
        return logs_ / ("client-" + std::to_string (index) + ".jsonl");
    }
    std::string start (const nlohmann::json *attached = nullptr)
    {
        if (attached) {
            return nonempty (*attached, "sessionEndpoint");
        }
        if (!multi_) {
            definitions_["single"] = "single";
            return nonempty (start_node ("single").second, "streamEndpoint");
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
        // Start the bootstrap owner before another host can claim Matchmaking.
        definitions_ = {{"matchA", "match"}, {"matchB", "match"}, {"session", "session"}};
        start_node ("matchA");
        start_node ("matchB");
        const auto ready = start_node ("session").second;
        const auto stream = ready.at ("streamEndpoint").get<std::string> ();
        return stream;
    }
    Process &node (const std::string &id) { return *active_.at (id)->process; }
    void replace (const std::string &id)
    {
        auto *old = active_.at (id);
        stop_node (*old);
        start_node (id, true);
    }
    nlohmann::json start_server ()
    {
        nlohmann::json endpoints{{"sessionEndpoint", start ()}};
        return endpoints;
    }
    std::string client_addresses (const nlohmann::json &state) const
    {
        return nonempty (state, "sessionEndpoint");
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
