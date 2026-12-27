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
    std::string project_, accounts_;
    std::map<std::string, std::string> redis_, etcd_, endpoints_;
    std::string docker_project_;
    std::vector<std::string> containers_;
    static std::string environment (const char *name)
    {
        const auto *value = std::getenv (name);
        return value ? value : "";
    }
    std::vector<std::unique_ptr<Node>> nodes_;
    Node *channel_a1_ = nullptr;
    bool compose_started_ = false;
    int command_index_ = 0;
    std::vector<std::string> compose (std::initializer_list<std::string> args) const
    {
        std::vector<std::string> result{"docker",         "compose",
                                        "--project-name", project_,
                                        "--file",         (root_ / "docker-compose.yml").string ()};
        result.insert (result.end (), args);
        return result;
    }
    std::string run_command (const std::vector<std::string> &args)
    {
        const auto name = "command-" + std::to_string (++command_index_);
        Process process (args, logs_ / (name + ".out.log"), logs_ / (name + ".err.log"));
        require (process.wait_exit (Limits::startup) == 0,
                 "Command failed: " + args.front () + "; log " + name);
        return process.output ();
    }
    std::pair<Node *, nlohmann::json>
    start_node (const std::string &name, const std::string &role, bool replacement = false)
    {
        auto config = read_json (root_ / "server/config" / (name + ".json"));
        if (role == "accounts") {
            config["HttpEndpoint"] = "http://127.0.0.1:0";
            for (auto &world : config.at ("Worlds"))
                world["sessionEndpoint"] = endpoints_.at (world.at ("worldId").get<std::string> ());
        } else {
            const auto world = config.at ("WorldId").get<std::string> ();
            config["RedisEndpoint"] = redis_.at (world);
            config["KeyPrefix"] = project_ + ":world:" + world + ":";
            config["EtcdEndpoint"] = etcd_.at (world);
            config["LocationNamespace"] = "zlink";
            config["MeshEndpoint"] = "tcp://127.0.0.1:0";
        }
        const auto suffix = name + (replacement ? "-replacement" : "");
        const auto path = logs_ / (suffix + ".json");
        {
            std::ofstream output (path);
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
        std::vector<std::string> arguments{executable.string (), path.string ()};
        if (!docker_project_.empty ()) {
            const auto container =
              docker_project_ + "-" + logs_.filename ().string () + "-" + suffix;
            constexpr auto container_config = "/app/node.json";
            const auto image = environment ("MY_GAME_NODE_IMAGE");
            const auto runner = environment ("MY_GAME_RUNNER_CONTAINER");
            require (!image.empty () && !runner.empty (), "Missing Docker runner settings");
            run_command ({"docker", "create", "-i", "--name", container, "--label",
                          "my-game.e2e=" + docker_project_, "--network", "container:" + runner,
                          image, "/app/bin/my-game-" + role, container_config});
            containers_.push_back (container);
            run_command ({"docker", "cp", path.string (), container + ":" + container_config});
            arguments = {"docker", "start", "-a", "-i", container};
        }
        node->process = std::make_unique<Process> (arguments, logs_ / (suffix + ".out.log"),
                                                   logs_ / (suffix + ".err.log"), suffix);
        auto *result = node.get ();
        nodes_.push_back (std::move (node));
        const auto line = result->process->wait_line (Control::ready);
        const auto ready =
          nlohmann::json::parse (line.substr (std::string (Control::ready).size ()));
        require (ready.at ("id") == config.at ("Id"), "Node readiness ID mismatch");
        const auto endpoint =
          ready.at (role == "accounts" ? "endpoint" : "meshEndpoint").get<std::string> ();
        require (!endpoint.empty () && !endpoint.ends_with (":0"),
                 "Bound endpoint was not published");
        if (config.contains ("StreamEndpoint") && config.at ("StreamEndpoint").is_string ()) {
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
    void start (const nlohmann::json *attached = nullptr)
    {
        if (attached) {
            endpoints_ = attached->at ("sessionEndpoints").get<decltype (endpoints_)> ();
            accounts_ = nonempty (*attached, "accountsEndpoint");
            return;
        }
        if (docker_project_.empty ()) {
            compose_started_ = true;
            run_command (
              compose ({"up", "--detach", "--wait", "locationA", "locationB", "dbA", "dbB"}));
            for (const auto *world : {"A", "B"}) {
                auto endpoint =
                  run_command (compose ({"port", std::string ("location") + world, "2379"}));
                endpoint.erase (endpoint.find_last_not_of ("\r\n ") + 1);
                require (endpoint.starts_with ("127.0.0.1:") && !endpoint.ends_with (":0"),
                         "Location server endpoint missing");
                etcd_[world] = "http://" + endpoint;
                auto redis_endpoint =
                  run_command (compose ({"port", std::string ("db") + world, "6379"}));
                redis_endpoint.erase (redis_endpoint.find_last_not_of ("\r\n ") + 1);
                require (redis_endpoint.starts_with ("127.0.0.1:")
                           && !redis_endpoint.ends_with (":0"),
                         "Redis endpoint missing");
                redis_[world] = redis_endpoint;
            }
        } else {
            etcd_["A"] = "http://locationA:2379";
            etcd_["B"] = "http://locationB:2379";
            redis_["A"] = "dbA:6379";
            redis_["B"] = "dbB:6379";
        }
        channel_a1_ = start_node ("channelA1", "channel").first;
        start_node ("channelA2", "channel");
        start_node ("channelB", "channel");
        for (const auto *world : {"A", "B"}) {
            const auto ready = start_node (std::string ("session") + world, "session").second;
            const auto endpoint = ready.at ("streamEndpoint").get<std::string> ();
            endpoints_[world] = endpoint;
        }
        accounts_ = start_node ("accounts", "accounts").second.at ("endpoint");
    }
    const std::string &endpoint (const std::string &world) const { return endpoints_.at (world); }
    const std::string &accounts () const { return accounts_; }
    void drain_channel_a1 ()
    {
        auto &process = *channel_a1_->process;
        process.command (Control::drain);
        process.wait_line (Control::requested, Limits::relocation);
        process.wait_line (Control::relocated, Limits::relocation);
        process.wait_line (Control::safe, Limits::safe);
    }
    void create_update_zone ()
    {
        channel_a1_->process->command (Control::create_update_zone);
        channel_a1_->process->wait_line (Control::update_zone_created, Limits::packet);
    }
    void replace_channel_a1 ()
    {
        stop_node (*channel_a1_);
        channel_a1_ = start_node ("channelA1", "channel", true).first;
    }
    nlohmann::json start_server ()
    {
        start ();
        return {{"sessionEndpoints", endpoints_}, {"accountsEndpoint", accounts_}};
    }
    std::string client_addresses (const nlohmann::json &) const
    {
        return "world A " + endpoint ("A") + ", world B " + endpoint ("B") + "; world directory "
               + accounts ();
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
