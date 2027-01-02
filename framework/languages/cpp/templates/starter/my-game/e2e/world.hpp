#pragma once
#include "process.hpp"
#include <random>
#include <iostream>
#include <cstdlib>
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
    struct Node
    {
        std::unique_ptr<Process> process;
        bool stopped = false;
        std::string name;
    };
    std::filesystem::path root_, bin_, logs_;
    std::string project_;
    std::string docker_project_;
    std::vector<std::string> containers_;
    static std::string environment (const char *name)
    {
        const auto *value = std::getenv (name);
        return value ? value : "";
    }
    std::vector<std::unique_ptr<Node>> nodes_;
    Node *session_ = nullptr;
    int command_index_ = 0;
    std::string run_command (const std::vector<std::string> &arguments)
    {
        const auto name = "command-" + std::to_string (++command_index_);
        Process process (arguments, logs_ / (name + ".out.log"), logs_ / (name + ".err.log"));
        require (process.wait_exit (Limits::startup) == 0,
                 "Command failed: " + arguments.front () + "; log " + name);
        return process.output ();
    }
    std::pair<Node *, nlohmann::json> start_node (const std::string &name)
    {
        std::osyncstream (std::cout) << "[" << name << "] Starting" << std::endl;
        auto node = std::make_unique<Node> ();
        node->name = name;
        auto executable = bin_ / "my-game-server";
#ifdef _WIN32
        executable += ".exe";
#endif
        std::vector<std::string> arguments{executable.string ()};
        if (!docker_project_.empty ()) {
            const auto container = docker_project_ + "-" + logs_.filename ().string () + "-" + name;
            const auto image = environment ("MY_GAME_NODE_IMAGE");
            const auto runner = environment ("MY_GAME_RUNNER_CONTAINER");
            require (!image.empty () && !runner.empty (), "Missing Docker runner settings");
            run_command ({"docker", "create", "-i", "--name", container, "--label",
                          "my-game.e2e=" + docker_project_, "--network", "container:" + runner,
                          "--env", "STREAM_BIND=ws://127.0.0.1:0", image, "/app/bin/my-game-server"});
            containers_.push_back (container);
            arguments = {"docker", "start", "-a", "-i", container};
        }
        node->process = std::make_unique<Process> (arguments, logs_ / (name + ".out.log"),
                                                   logs_ / (name + ".err.log"), name);
        auto *result = node.get ();
        nodes_.push_back (std::move (node));
        const auto line = result->process->wait_line (Control::ready);
        const auto ready =
          nlohmann::json::parse (line.substr (std::string (Control::ready).size ()));
        require (ready.at ("id") == name, "Node readiness ID mismatch");
        const auto mesh = ready.at ("meshEndpoint").get<std::string> ();
        require (!mesh.empty () && !mesh.ends_with (":0"),
                 "Framework did not publish the bound mesh endpoint");
        const auto stream = ready.at ("streamEndpoint").get<std::string> ();
        require (stream.starts_with ("ws://") && !stream.ends_with (":0"),
                 "Framework did not publish a bound WebSocket STREAM endpoint: " + stream);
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
    World (std::filesystem::path root, std::filesystem::path bin) :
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
            return nonempty (*attached, "sessionEndpoint");
        }
        const auto [node, ready] = start_node ("single");
        session_ = node;
        auto stream = ready.at ("streamEndpoint").get<std::string> ();
        if (stream.starts_with ("ws://0.0.0.0:"))
            stream.replace (5, 7, "127.0.0.1");
        return stream;
    }
    Process &session () { return *session_->process; }
    void stop_session () { stop_node (*session_); }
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
        for (const auto &failure : failures)
            std::cerr << "Cleanup failed: " << failure << std::endl;
        require (failures.empty (), "Run cleanup failed");
    }
};
}
