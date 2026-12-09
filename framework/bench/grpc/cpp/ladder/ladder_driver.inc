/* SPDX-License-Identifier: LicenseRef-zlink-License-1.0 */
// Included inside the existing bench driver's anonymous namespace.
class ladder_driver_t final : public driver_t
{
  public:
    ladder_driver_t (const options_t &options, int window, bool command, int level) :
        driver_t (options, window, command), _level (level == 1 ? 0 : level),
        _target (zlink::routing_id_t::from (options.ladder_target_rid))
    {
        const auto rid = zlink::routing_id_t::from ("bench-ladder-" + std::to_string (::getpid ()));
        if (level == 7)
            _completion_owner.emplace ();
        if (level >= 0) {
            _owner = std::make_unique<ladder::fw::runtime::mesh::raw_mesh_node_owner_t> (
              ladder::owner_options (rid, "tcp://127.0.0.1:0"));
            _owner->ablation_start ();
            _socket = &_owner->ablation_socket ();
        } else {
            _context = std::make_unique<zlink::context_t> ();
            _poller = std::make_unique<zlink::poller_t> ();
            _raw_socket = std::make_unique<zlink::router_socket_t> (*_context);
            _socket = _raw_socket.get ();
            _socket->set_routing_id (rid);
            _socket->bind ("tcp://127.0.0.1:0");
            _poller->add (*_socket, zlink::poll_event_flag_t::pollin
                                 | zlink::poll_event_flag_t::pollcompletion, 1);
            _local = ladder::descriptor (rid, _socket->options ().last_endpoint ());
        }
        _socket->connect (options.framework_endpoint);
        prepare_streams (stream_count ());
        std::fprintf (stderr, "#4350 source L%d: %s\n", level,
                      _owner ? "real raw_mesh_node_owner_t; binding completion"
                             : "raw binding peer; canonical wire/admission adapter");
        _completion_thread = std::thread ([this] {
            pthread_setname_np (pthread_self (), "ladder-binding");
            try {
                if (_owner) {
                    zlink::poll_event_t event{};
                    while (!_stop)
                        _owner->ablation_poller ().wait (&event, 1, std::chrono::milliseconds (50));
                } else {
                    while (!_stop) {
                        zlink::poll_event_t event{};
                        if (!_poller->wait (&event, 1, std::chrono::milliseconds (50)))
                            continue;
                        zlink::received_t received;
                        while (_socket->recv (received, zlink::recv_flags_t::dontwait) == 0)
                            receive_control (received);
                    }
                }
            } catch (const std::exception &error) {
                std::fprintf (stderr, "ladder completion: %s\n", error.what ());
                _failed = true;
            }
        });
    }
    ~ladder_driver_t () override
    {
        _stop = true;
        _completion_thread.join ();
    }
    bool await_ready (int timeout_ms) override
    {
        const auto deadline = clock_t_::now () + std::chrono::milliseconds (timeout_ms);
        if (_level < 0) {
            const auto hello = ladder::protocol::encode_route_mesh_admission (
              ladder::protocol::command::hello, _local);
            while (clock_t_::now () < deadline && !_failed) {
                if (_admitted) {
                    ladder::control (*_socket, _target, ladder::protocol::encode_route_mesh_admission (
                      ladder::protocol::command::admit, _local));
                    return true;
                }
                try { ladder::control (*_socket, _target, hello); }
                catch (const zlink::submit_error_t &error) {
                    if (error.result () != zlink::submit_result_t::not_connected)
                        throw;
                }
                std::this_thread::sleep_for (std::chrono::milliseconds (50));
            }
            return false;
        }
        while (clock_t_::now () < deadline && !_failed) {
            auto stream = std::make_shared<stream_t> (0, deadline, _run_id, phase_warmup, 1024);
            stream->counters.enter ();
            ++stream->counters.submitted;
            try { submit (stream, 0, 0); }
            catch (const std::exception &) {
                std::this_thread::sleep_for (std::chrono::milliseconds (50));
                continue;
            }
            std::unique_lock lock (stream->mutex);
            stream->changed.wait_until (lock, deadline, [&] { return stream->counters.outstanding == 0; });
            if (stream->counters.completed > 0)
                return true;
            std::this_thread::sleep_for (std::chrono::milliseconds (50));
        }
        return false;
    }
  private:
    void receive_control (zlink::received_t &received)
    {
        if (!ladder::handle_control (*_socket, received, _local, &_admitted))
            throw std::runtime_error ("unexpected binding client receive");
    }
    void prepare_streams (int count) override
    {
        _encoders.clear ();
        if (_level == 0)
            return;
        for (int i = 0; i < count; ++i)
            _encoders.emplace_back (std::make_unique<ladder::encoder_t> (_level));
    }
    template <typename Work> auto submit_on_owner (Work &&work)
    {
        if (_level >= 5)
            return _owner->ablation_submit_on_owner (std::forward<Work> (work));
        return std::forward<Work> (work) ();
    }

    using registry_t = ladder::fw::runtime::foundation::operation_registry_t;
    using terminal_t = ladder::fw::runtime::foundation::operation_terminal_t;
    using call_id_t = ladder::fw::runtime::foundation::call_id_t;
    using wire_parts_t = std::array<zlink::message_t, 2>;

    call_id_t operation_id (uint64_t reply_route) const
    {
        return {_owner->startup_descriptor ().lifecycle_generation, reply_route};
    }

    static void finish_registered_failure (const std::shared_ptr<stream_t> &stream, uint64_t seq,
                                           terminal_t terminal, std::exception_ptr failure)
    {
        try {
            if (failure)
                std::rethrow_exception (failure);
            throw std::runtime_error (terminal == terminal_t::timed_out
                                        ? "Framework request deadline expired"
                                        : "Framework operation stopped");
        } catch (const std::exception &error) {
            stream->finish (0, nullptr, seq, &error);
        }
    }

    void submit_registered_send (wire_parts_t &parts, std::shared_ptr<stream_t> stream,
                                 uint64_t seq)
    {
        submit_on_owner ([&] {
            auto submission = _socket->send (_target).message (parts[0]).message (parts[1]).async ();
            const auto result = static_cast<zlink::submit_result_t> (submission.result);
            if (result == zlink::submit_result_t::ok) {
                stream->finish (0, nullptr, seq);
                stream->admit ();
                return;
            }
            if (result != zlink::submit_result_t::backpressured) {
                const zlink::submit_error_t error (result);
                stream->finish (0, nullptr, seq, &error);
                stream->admit (false);
                return;
            }

            const auto registry = _owner->operation_registry ();
            const auto id = operation_id (++_next_operation);
            auto failure = std::make_shared<std::exception_ptr> ();
            if (!registry->register_operation (
                  id, registry_t::clock_t::time_point::max (),
                  [stream, seq, failure] (terminal_t terminal, auto) {
                      if (terminal == terminal_t::completed)
                          stream->finish (0, nullptr, seq);
                      else
                          finish_registered_failure (stream, seq, terminal, *failure);
                      stream->admit (terminal == terminal_t::completed);
                  }))
                throw std::runtime_error ("Framework send registration failed");
            observe_binding (std::move (submission.admitted),
              [registry, id] { registry->complete (id, zlink::message_t{}); },
              [registry, id, failure] (const auto &) {
                  registry->fail (id, terminal_t::transport_failed, zlink::message_t{},
                                  [&] { *failure = std::current_exception (); });
              });
        });
    }

    template <typename Complete>
    void submit_registered_request (wire_parts_t &parts, std::shared_ptr<stream_t> stream,
                                    uint64_t seq, uint64_t reply_route,
                                    registry_t::clock_t::time_point deadline,
                                    std::chrono::milliseconds timeout, Complete complete)
    {
        struct terminal_value_t
        {
            std::vector<zlink::message_t> reply;
            std::exception_ptr failure;
        };
        const auto registry = _owner->operation_registry ();
        const auto id = operation_id (reply_route);
        auto value = std::make_shared<terminal_value_t> ();
        submit_on_owner ([&] {
            if (!registry->register_operation (
                  id, deadline, [stream, seq, value, complete] (terminal_t terminal, auto) {
                      if (terminal == terminal_t::completed)
                          complete (value->reply);
                      else
                          finish_registered_failure (stream, seq, terminal, value->failure);
                  }))
                throw std::runtime_error ("Framework request registration failed");
            try {
                auto submission = _socket->request (_target).message (parts[0]).message (parts[1])
                  .timeout (timeout).async ();
                const auto result = static_cast<zlink::submit_result_t> (submission.result);
                observe_binding (std::move (submission.reply),
                  [registry, id, value] (auto &reply) {
                      registry->complete (id, zlink::message_t{},
                                          [&] { value->reply = std::move (reply); });
                  },
                  [registry, id, value] (const auto &) {
                      registry->fail (id, terminal_t::transport_failed, zlink::message_t{},
                                      [&] { value->failure = std::current_exception (); });
                  });
                if (result == zlink::submit_result_t::backpressured)
                    observe_binding (std::move (submission.admitted),
                      [stream] { stream->admit (); },
                      [stream] (const auto &) { stream->admit (false); });
                else
                    stream->admit (result == zlink::submit_result_t::ok);
            } catch (const std::exception &) {
                registry->fail (id, terminal_t::transport_failed, zlink::message_t{},
                                [&] { value->failure = std::current_exception (); });
                stream->admit (false);
            }
        });
    }

    void submit (std::shared_ptr<stream_t> stream, int index, uint64_t seq) override
    {
        if (_level == 0) {
            submit_raw (*_socket, _target, std::move (stream), seq);
            return;
        }
        const auto reply_route = _level == 7 && !_command ? ++_next_operation : seq + 1;
        auto parts = _encoders[index]->encode (stream->size, stream->run_id, stream->phase, seq,
                                                _command, reply_route);
        if (_command) {
            if (_level == 7) {
                submit_registered_send (parts, std::move (stream), seq);
                return;
            }
            auto submission = submit_on_owner ([&] {
                return _socket->send (_target).message (parts[0]).message (parts[1]).async ();
            });
            observe_binding (std::move (submission.admitted),
              [stream, seq] { stream->finish (0, nullptr, seq); stream->admit (); },
              [stream, seq] (const auto &error) {
                  stream->finish (0, nullptr, seq, &error); stream->admit (false);
              });
        } else {
            const auto timeout = std::chrono::milliseconds (_options.request_timeout_ms);
            const auto level = _level;
            auto complete =
                [stream, seq, level, reply_route] (const auto &reply) {
                    try {
                        if (level >= 0 && level < 3) {
                            if (reply.size () != 2)
                                throw std::runtime_error ("invalid raw reply part count");
                            payload_t payload;
                            if (!payload.ParseFromArray (reply[1].data (), static_cast<int> (reply[1].size ())))
                                throw std::runtime_error ("invalid raw reply protobuf");
                            stream->finish (0, &payload, seq);
                            return;
                        }
                        const auto wire = ladder::protocol::decode_reply_header (
                          ladder::protocol::message_bytes (reply.at (0)));
                        if (wire.correlation != reply_route || wire.terminal_result != 0)
                            throw std::runtime_error ("invalid service reply correlation/terminal");
                        auto views = ladder::application_views (reply);
                        if (level >= 4) {
                            const auto header = ladder::messaging::envelope_codec_t{}.decode_header (
                              views.at (0), false).value ();
                            const auto payload = ladder::decode_typed (header, views.at (1));
                            stream->finish_bytes (0, payload.body.data (), payload.body.size (), seq);
                        } else if (level < 0) {
                            payload_t payload;
                            if (!payload.ParseFromArray (views[1].data (), static_cast<int> (views[1].size ())))
                                throw std::runtime_error ("invalid raw reply protobuf");
                            stream->finish (0, &payload, seq);
                        } else {
                            ladder::messaging::envelope_codec_t{}.decode_header (views.at (0), false).value ();
                            const auto body = ladder::fixed_body (views[1], stream->size);
                            stream->finish_bytes (0, body.data (), body.size (), seq);
                        }
                    } catch (const std::exception &error) {
                        stream->finish (0, nullptr, seq, &error);
                    }
                };
            if (_level == 7) {
                submit_registered_request (parts, stream, seq, reply_route,
                                           registry_t::clock_t::now () + timeout, timeout, complete);
                return;
            }
            auto submission = submit_on_owner ([&] {
                return _socket->request (_target).message (parts[0]).message (parts[1])
                  .timeout (timeout).async ();
            });
            observe_binding (std::move (submission.reply), complete,
              [stream, seq] (const auto &error) { stream->finish (0, nullptr, seq, &error); });
            observe_binding (std::move (submission.admitted),
              [stream] { stream->admit (); },
              [stream] (const auto &) { stream->admit (false); });
        }
    }
    int _level;
    std::atomic<uint64_t> _next_operation{0};
    std::unique_ptr<zlink::context_t> _context;
    std::optional<ladder::fw::completion_owner_t> _completion_owner;
    std::unique_ptr<ladder::fw::runtime::mesh::raw_mesh_node_owner_t> _owner;
    std::unique_ptr<zlink::router_socket_t> _raw_socket;
    zlink::router_socket_t *_socket = nullptr;
    zlink::routing_id_t _target;
    ladder::fw::runtime::mesh::service_node_descriptor_t _local;
    std::unique_ptr<zlink::poller_t> _poller;
    std::atomic<bool> _stop{false}, _admitted{false}, _failed{false};
    std::thread _completion_thread;
    std::vector<std::unique_ptr<ladder::encoder_t>> _encoders;
};
