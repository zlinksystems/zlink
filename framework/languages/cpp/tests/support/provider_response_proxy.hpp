/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <boost/asio.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

namespace zlink::framework::test
{
enum class response_loss_t
{
    disconnect,
    timeout
};

class provider_response_proxy_t
{
    using tcp = boost::asio::ip::tcp;

  public:
    using request_transform_t = std::function<std::string (std::string_view)>;

    provider_response_proxy_t (std::string_view host,
                               std::string_view port,
                               response_loss_t loss,
                               std::string_view marker,
                               bool armed = true,
                               std::function<request_transform_t ()> make_request_transform = {}) :
        _target (tcp::resolver (_io).resolve (host, port)),
        _listener (_io, {boost::asio::ip::address_v4::loopback (), 0}),
        _port (_listener.local_endpoint ().port ()),
        _loss (loss),
        _marker (marker),
        _armed (armed),
        _make_request_transform (std::move (make_request_transform))
    {
        accept ();
        _thread = std::thread ([this] { _io.run (); });
    }

    ~provider_response_proxy_t ()
    {
        _io.stop ();
        _thread.join ();
    }

    unsigned short port () const { return _port; }
    void arm () { _armed = true; }
    bool held () const { return _held; }
    bool idle () const { return _connections == 0; }
    void release ()
    {
        boost::asio::post (_io, [this] {
            if (auto resume = std::exchange (_resume_response, {}))
                resume ();
        });
    }

  private:
    struct connection_t : std::enable_shared_from_this<connection_t>
    {
        explicit connection_t (provider_response_proxy_t &proxy, tcp::socket client) :
            proxy (proxy),
            client (std::move (client)),
            server (proxy._io),
            transform_request (proxy._make_request_transform ? proxy._make_request_transform ()
                                                             : request_transform_t{})
        {
            ++proxy._connections;
        }

        ~connection_t () { --proxy._connections; }

        void start ()
        {
            boost::asio::async_connect (server, proxy._target,
                                        [self = shared_from_this ()] (auto error, auto) {
                                            if (error) {
                                                self->close ();
                                                return;
                                            }
                                            self->forward (false);
                                            self->forward (true);
                                        });
        }

        void close ()
        {
            boost::system::error_code error;
            client.close (error);
            server.close (error);
        }

        bool hold_response (std::string_view data)
        {
            if (!proxy._armed)
                return false;
            if (!proxy._marker.empty ()) {
                tail.append (data);
                if (tail.find (proxy._marker) == std::string::npos) {
                    const auto keep = std::min (tail.size (), proxy._marker.size () - 1);
                    tail.erase (0, tail.size () - keep);
                    return false;
                }
            }
            proxy._armed = false;
            return true;
        }

        void forward (bool downstream)
        {
            auto &input = downstream ? server : client;
            auto &buffer = downstream ? response : request;
            input.async_read_some (
              boost::asio::buffer (buffer),
              [self = shared_from_this (), downstream] (auto error, std::size_t length) {
                  if (error) {
                      self->close ();
                      return;
                  }
                  auto &buffer = downstream ? self->response : self->request;
                  if (downstream && self->hold_response ({buffer.data (), length})) {
                      if (self->proxy._loss == response_loss_t::disconnect)
                          self->close ();
                      else
                          self->proxy._resume_response = [self, length] {
                              self->write (true, length);
                          };
                      self->proxy._held = true;
                      return;
                  }
                  self->write (downstream, length);
              });
        }

        void write (bool downstream, std::size_t length)
        {
            auto &output = downstream ? client : server;
            auto &buffer = downstream ? response : request;
            auto data = boost::asio::buffer (buffer, length);
            if (!downstream && transform_request) {
                transformed_request = transform_request ({request.data (), length});
                if (transformed_request.empty ()) {
                    forward (false);
                    return;
                }
                data = boost::asio::buffer (transformed_request);
            }
            boost::asio::async_write (
              output, data, [self = shared_from_this (), downstream] (auto error, std::size_t) {
                  if (error)
                      self->close ();
                  else
                      self->forward (downstream);
              });
        }

        provider_response_proxy_t &proxy;
        tcp::socket client;
        tcp::socket server;
        std::array<char, 8192> request;
        std::array<char, 8192> response;
        std::string tail;
        request_transform_t transform_request;
        std::string transformed_request;
    };

    void accept ()
    {
        _listener.async_accept ([this] (auto error, tcp::socket client) {
            if (!error) {
                std::make_shared<connection_t> (*this, std::move (client))->start ();
                accept ();
            }
        });
    }

    std::atomic<std::size_t> _connections{0};
    boost::asio::io_context _io;
    const tcp::resolver::results_type _target;
    tcp::acceptor _listener;
    const unsigned short _port;
    const response_loss_t _loss;
    const std::string _marker;
    std::atomic<bool> _armed;
    std::atomic<bool> _held{false};
    std::function<void ()> _resume_response;
    const std::function<request_transform_t ()> _make_request_transform;
    std::thread _thread;
};
} // namespace zlink::framework::test
