/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <array>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>

#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#else
#include <unistd.h>
#endif

namespace zlink::framework::test
{
// Captures C stderr (fd 2), including writes from telemetry worker threads.
class fd_stderr_capture_t final
{
  public:
    fd_stderr_capture_t ()
    {
#ifdef _WIN32
        if (::_pipe (_pipe, 4096, _O_BINARY) != 0)
#else
        if (::pipe (_pipe) != 0)
#endif
            throw std::runtime_error ("cannot create stderr capture pipe");
        _saved = duplicate (2);
        if (_saved < 0) {
            close_pipe ();
            throw std::runtime_error ("cannot save stderr fd");
        }
        try {
            _reader = std::thread ([this] { read_pipe (); });
        }
        catch (...) {
            close_fd (_saved);
            close_pipe ();
            throw;
        }
        std::fflush (stderr);
        if (redirect (_pipe[1], 2) < 0) {
            close_fd (_pipe[1]);
            _pipe[1] = -1;
            _reader.join ();
            close_fd (_pipe[0]);
            close_fd (_saved);
            throw std::runtime_error ("cannot redirect stderr fd");
        }
    }

    fd_stderr_capture_t (const fd_stderr_capture_t &) = delete;
    fd_stderr_capture_t &operator= (const fd_stderr_capture_t &) = delete;
    ~fd_stderr_capture_t () { close (); }

    void close () noexcept
    {
        if (_saved < 0)
            return;
        std::fflush (stderr);
        if (redirect (_saved, 2) < 0)
            std::abort ();
        close_fd (_saved);
        _saved = -1;
        close_fd (_pipe[1]);
        _pipe[1] = -1;
        _reader.join ();
        close_fd (_pipe[0]);
        _pipe[0] = -1;
    }

    std::string text () const
    {
        std::lock_guard<std::mutex> lock (_mutex);
        return _text;
    }

  private:
    static int duplicate (int fd)
    {
#ifdef _WIN32
        return ::_dup (fd);
#else
        return ::dup (fd);
#endif
    }

    static int redirect (int source, int target)
    {
#ifdef _WIN32
        return ::_dup2 (source, target);
#else
        return ::dup2 (source, target);
#endif
    }

    static void close_fd (int fd)
    {
#ifdef _WIN32
        ::_close (fd);
#else
        ::close (fd);
#endif
    }

    void close_pipe ()
    {
        close_fd (_pipe[0]);
        close_fd (_pipe[1]);
    }

    void read_pipe ()
    {
        std::array<char, 4096> bytes;
        for (;;) {
#ifdef _WIN32
            const auto count =
              ::_read (_pipe[0], bytes.data (), static_cast<unsigned> (bytes.size ()));
#else
            const auto count = ::read (_pipe[0], bytes.data (), bytes.size ());
#endif
            if (count == 0)
                return;
            if (count < 0) {
                if (errno == EINTR)
                    continue;
                return;
            }
            std::lock_guard<std::mutex> lock (_mutex);
            _text.append (bytes.data (), static_cast<std::size_t> (count));
        }
    }

    int _pipe[2]{-1, -1};
    int _saved = -1;
    std::thread _reader;
    mutable std::mutex _mutex;
    std::string _text;
};
} // namespace zlink::framework::test
