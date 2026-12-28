/* SPDX-License-Identifier: MPL-2.0 */

//  On Windows a child process started with bInheritHandles gets a copy of
//  every inheritable handle. None of the sockets that Core creates may be one.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#if defined __unix__ || defined __APPLE__
#include <arpa/inet.h>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#if defined __unix__ || defined __APPLE__
static const char *test_program_path;
#endif

#if defined ZLINK_HAVE_WINDOWS
#include <iphlpapi.h>

#include <algorithm>
#include <chrono>
#include <future>
#include <set>
#include <stdlib.h>
#include <string.h>
#include <string>
#include <vector>

namespace
{
const char child_argument[] = "--wait-for-stdin";

typedef std::set<SOCKET> sockets_t;

//  Handles are small multiples of four.
const SOCKET handle_limit = 0x10000;

//  Handles that came from other processes. Never ask what they are: on a pipe
//  that another process is reading, getsockopt does not return.
std::set<HANDLE> inherited_handles;

//  Only looks at the handle table, not at the objects. Everything inherited is
//  inheritable in turn, but standard handles can also come as plain copies.
void find_inherited_handles ()
{
    for (SOCKET handle = 4; handle < handle_limit; handle += 4) {
        DWORD flags;
        if (GetHandleInformation (reinterpret_cast<HANDLE> (handle), &flags)
            && (flags & HANDLE_FLAG_INHERIT))
            inherited_handles.insert (reinterpret_cast<HANDLE> (handle));
    }
    inherited_handles.insert (GetStdHandle (STD_INPUT_HANDLE));
    inherited_handles.insert (GetStdHandle (STD_OUTPUT_HANDLE));
    inherited_handles.insert (GetStdHandle (STD_ERROR_HANDLE));
}

//  The sockets of this process
sockets_t find_sockets ()
{
    sockets_t sockets;
    for (SOCKET handle = 4; handle < handle_limit; handle += 4) {
        DWORD flags;
        int type;
        int length = sizeof type;
        if (GetHandleInformation (reinterpret_cast<HANDLE> (handle), &flags)
            && inherited_handles.count (reinterpret_cast<HANDLE> (handle)) == 0
            && GetFileType (reinterpret_cast<HANDLE> (handle)) == FILE_TYPE_PIPE
            && getsockopt (handle, SOL_SOCKET, SO_TYPE, reinterpret_cast<char *> (&type), &length)
                 == 0)
            sockets.insert (handle);
    }
    return sockets;
}

int socket_option (SOCKET socket_, int name_)
{
    int value = 0;
    int length = sizeof value;
    getsockopt (socket_, SOL_SOCKET, name_, reinterpret_cast<char *> (&value), &length);
    return value;
}

int inet_port (const sockaddr_storage &address_)
{
    return address_.ss_family == AF_INET
             ? ntohs (reinterpret_cast<const sockaddr_in &> (address_).sin_port)
             : 0;
}

//  What Core uses the socket for, seen from the endpoint port
const char *role_of (SOCKET socket_, int port_)
{
    sockaddr_storage local, peer;
    int local_length = sizeof local;
    int peer_length = sizeof peer;
    if (getsockname (socket_, reinterpret_cast<sockaddr *> (&local), &local_length) != 0)
        return "waiting accept";
    if (socket_option (socket_, SO_TYPE) == SOCK_DGRAM)
        return "datagram";
    if (socket_option (socket_, SO_ACCEPTCONN))
        return "listening";
    if (getpeername (socket_, reinterpret_cast<sockaddr *> (&peer), &peer_length) == 0) {
        if (inet_port (local) == port_)
            return "accepted";
        if (inet_port (peer) == port_)
            return "connecting";
    }
    return "wake-up";
}

typedef std::set<std::string> roles_t;

std::string to_string (const roles_t &roles_)
{
    std::string text;
    for (roles_t::const_iterator it = roles_.begin (); it != roles_.end (); ++it)
        text += " [" + *it + "]";
    return text;
}

//  Waits until Core has a socket of every given role, then says which of these
//  roles are inheritable. Returns an empty text if all is well, so that the
//  caller can close its sockets before it fails. Core posts its next accept
//  right after a connection arrived: a role missing after the limit never comes.
std::string find_problem (int port_, const roles_t &expected_roles_)
{
    const std::chrono::steady_clock::time_point limit =
      std::chrono::steady_clock::now () + std::chrono::seconds (15);
    sockets_t sockets;
    roles_t roles;
    for (;;) {
        roles.clear ();
        sockets = find_sockets ();
        for (sockets_t::const_iterator it = sockets.begin (); it != sockets.end (); ++it)
            roles.insert (role_of (*it, port_));
        if (std::includes (roles.begin (), roles.end (), expected_roles_.begin (),
                           expected_roles_.end ()))
            break;
        if (std::chrono::steady_clock::now () > limit)
            return "expected sockets:" + to_string (expected_roles_)
                   + ", found only:" + to_string (roles);
        msleep (10);
    }

    roles_t inheritable;
    for (sockets_t::const_iterator it = sockets.begin (); it != sockets.end (); ++it) {
        DWORD flags = 0;
        if (GetHandleInformation (reinterpret_cast<HANDLE> (*it), &flags)
            && (flags & HANDLE_FLAG_INHERIT) && expected_roles_.count (role_of (*it, port_)) != 0)
            inheritable.insert (role_of (*it, port_));
    }
    return inheritable.empty () ? std::string () : "inheritable:" + to_string (inheritable);
}

int port_of (const char *endpoint_)
{
    return atoi (strrchr (endpoint_, ':') + 1);
}

//  A listening socket belongs to the process that created it, also when only
//  a child still holds it.
bool own_port_is_listening (int port_)
{
    std::vector<char> buffer;
    DWORD size = 0;
    DWORD rc;
    while ((rc = GetExtendedTcpTable (buffer.empty () ? NULL : &buffer[0], &size, FALSE, AF_INET,
                                      TCP_TABLE_OWNER_PID_LISTENER, 0))
           == ERROR_INSUFFICIENT_BUFFER)
        buffer.resize (size);
    TEST_ASSERT_EQUAL_INT (NO_ERROR, rc);

    const MIB_TCPTABLE_OWNER_PID *table =
      reinterpret_cast<const MIB_TCPTABLE_OWNER_PID *> (&buffer[0]);
    for (DWORD i = 0; i < table->dwNumEntries; ++i)
        if (table->table[i].dwOwningPid == GetCurrentProcessId ()
            && ntohs (static_cast<u_short> (table->table[i].dwLocalPort)) == port_)
            return true;
    return false;
}

struct pair_t
{
    pair_t (void *ctx_, const std::string &transport_) :
        server (zlink_socket (ctx_, ZLINK_SOCKET_PAIR)),
        client (zlink_socket (ctx_, ZLINK_SOCKET_PAIR)),
        secure (transport_ == "tls" || transport_ == "wss")
    {
        TEST_ASSERT_NOT_NULL (server);
        TEST_ASSERT_NOT_NULL (client);
        if (secure) {
            files = make_tls_test_files ();
            const int trust_system = 0;
            set (client, ZLINK_OPT_TLS_TRUST_SYSTEM, &trust_system, sizeof trust_system);
            set (client, ZLINK_OPT_TLS_CA, files.ca_cert.c_str (), files.ca_cert.size ());
            set (client, ZLINK_OPT_TLS_HOSTNAME, "localhost", strlen ("localhost"));
            set (server, ZLINK_OPT_TLS_CERT, files.server_cert.c_str (), files.server_cert.size ());
            set (server, ZLINK_OPT_TLS_KEY, files.server_key.c_str (), files.server_key.size ());
        }
        test_bind (server, (transport_ + "://127.0.0.1:*").c_str (), endpoint, sizeof endpoint);
    }

    void connect ()
    {
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint));
        send_string_expect_success (client, "hello", 0);
        recv_string_expect_success (server, "hello", 0);
    }

    void close ()
    {
        close_zero_linger (client);
        close_zero_linger (server);
        if (secure)
            cleanup_tls_test_files (files);
    }

    static void set (void *socket_, zlink_option_t option_, const void *value_, size_t size_)
    {
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (socket_, option_, value_, size_));
    }

    void *server;
    void *client;
    bool secure;
    tls_test_files_t files;
    char endpoint[MAX_SOCKET_STRING];
};

//  This program again, holding a copy of every inheritable handle and waiting
//  until the parent closes its end of the pipe
class child_t
{
  public:
    child_t ()
    {
        SECURITY_ATTRIBUTES inherit = {sizeof inherit, NULL, TRUE};
        HANDLE child_stdin;
        TEST_ASSERT_TRUE (CreatePipe (&child_stdin, &_stdin, &inherit, 0));
        TEST_ASSERT_TRUE (SetHandleInformation (_stdin, HANDLE_FLAG_INHERIT, 0));

        char program[MAX_PATH];
        TEST_ASSERT_TRUE (GetModuleFileNameA (NULL, program, sizeof program) != 0);
        std::string command = std::string ("\"") + program + "\" " + child_argument;
        STARTUPINFOA startup;
        memset (&startup, 0, sizeof startup);
        startup.cb = sizeof startup;
        startup.dwFlags = STARTF_USESTDHANDLES;
        startup.hStdInput = child_stdin;
        TEST_ASSERT_TRUE (
          CreateProcessA (NULL, &command[0], NULL, NULL, TRUE, 0, NULL, NULL, &startup, &_process));
        CloseHandle (child_stdin);
    }

    bool running () const { return WaitForSingleObject (_process.hProcess, 0) == WAIT_TIMEOUT; }

    void stop ()
    {
        CloseHandle (_stdin);
        WaitForSingleObject (_process.hProcess, INFINITE);
        CloseHandle (_process.hThread);
        CloseHandle (_process.hProcess);
    }

  private:
    HANDLE _stdin;
    PROCESS_INFORMATION _process;
};

void check_flags (const char *transport_)
{
    if (!zlink_has (transport_))
        TEST_IGNORE_MESSAGE ("transport not available");

    pair_t pair (get_test_context (), transport_);
    pair.connect ();
    roles_t roles;
    roles.insert ("listening");
    roles.insert ("waiting accept");
    roles.insert ("accepted");
    roles.insert ("connecting");
    roles.insert ("wake-up");
    const std::string problem = find_problem (port_of (pair.endpoint), roles);
    pair.close ();

    TEST_ASSERT_TRUE_MESSAGE (problem.empty (), problem.c_str ());
}

void check_termination (const char *transport_)
{
    if (!zlink_has (transport_))
        TEST_IGNORE_MESSAGE ("transport not available");

    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    pair_t pair (ctx, transport_);
    //  Windows leaves the pending accept uncanceled only after another child that
    //  held the listening socket has ended (#790).
    child_t ended;
    ended.stop ();
    child_t child;
    pair.connect ();
    pair.close ();

    //  Without the child this takes milliseconds. When a child blocks it, only
    //  the end of the child lets it return, so stop waiting after a while.
    std::future<zlink_close_result_t> term = std::async (std::launch::async, zlink_ctx_term, ctx);
    const bool returned = term.wait_for (std::chrono::seconds (20)) == std::future_status::ready;
    const bool listening = own_port_is_listening (port_of (pair.endpoint));
    const bool child_was_running = child.running ();
    child.stop ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, term.get ());
    TEST_ASSERT_TRUE (child_was_running);
    TEST_ASSERT_TRUE_MESSAGE (returned, "zlink_ctx_term returned only after the child ended");
    TEST_ASSERT_FALSE_MESSAGE (listening, "the port is still listening after zlink_ctx_term");
}
}

void test_tcp_flags ()
{
    check_flags ("tcp");
}

void test_tls_flags ()
{
    check_flags ("tls");
}

void test_ws_flags ()
{
    check_flags ("ws");
}

void test_wss_flags ()
{
    check_flags ("wss");
}

#if defined ZLINK_HAVE_UDP
void test_udp_flags ()
{
    const uint8_t key[32] = {42};
    const uint64_t protocol_id = 790;
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    const zlink_stream_recv_mode_t mode = ZLINK_STREAM_RECV_MODE_PACKET;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_stream_option (stream, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_stream_option (stream, ZLINK_STREAM_OPT_UDP_PRIVATE_KEY, key, sizeof key));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (stream, ZLINK_STREAM_OPT_UDP_PROTOCOL_ID,
                                                        &protocol_id, sizeof protocol_id));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (stream, "udp://127.0.0.1:*"));

    //  Asio also makes a loopback pair that wakes its own select thread. It is
    //  inheritable and out of Core's reach, so only look at the UDP socket.
    roles_t roles;
    roles.insert ("datagram");
    const std::string problem = find_problem (0, roles);
    test_context_socket_close_zero_linger (stream);
    TEST_ASSERT_TRUE_MESSAGE (problem.empty (), problem.c_str ());
}
#endif

void test_tcp_termination ()
{
    check_termination ("tcp");
}

void test_tls_termination ()
{
    check_termination ("tls");
}

void test_ws_termination ()
{
    check_termination ("ws");
}

void test_wss_termination ()
{
    check_termination ("wss");
}
#elif defined __unix__ || defined __APPLE__
namespace
{
const char child_argument[] = "--wait-for-stdin";

unsigned short endpoint_port (const char *endpoint_)
{
    return static_cast<unsigned short> (atoi (strrchr (endpoint_, ':') + 1));
}

struct socket_roles_t
{
    bool listening;
    bool accepted;
    bool connecting;
};

socket_roles_t find_socket_roles (unsigned short port_)
{
    socket_roles_t roles = {false, false, false};
    struct rlimit limit;
    TEST_ASSERT_EQUAL_INT (0, getrlimit (RLIMIT_NOFILE, &limit));
    const rlim_t max_fd = limit.rlim_cur < 65536 ? limit.rlim_cur : 65536;
    for (int fd = 0; static_cast<rlim_t> (fd) < max_fd; ++fd) {
        const int descriptor_flags = fcntl (fd, F_GETFD);
        if (descriptor_flags < 0)
            continue;
        int type = 0;
        socklen_t type_size = sizeof (type);
        if (getsockopt (fd, SOL_SOCKET, SO_TYPE, &type, &type_size) != 0
            || type != SOCK_STREAM)
            continue;
        struct sockaddr_in local = {};
        socklen_t local_size = sizeof (local);
        if (getsockname (fd, reinterpret_cast<struct sockaddr *> (&local), &local_size) != 0)
            continue;
        int accepting = 0;
        socklen_t accepting_size = sizeof (accepting);
        if (getsockopt (fd, SOL_SOCKET, SO_ACCEPTCONN, &accepting, &accepting_size) == 0
            && accepting && ntohs (local.sin_port) == port_) {
            TEST_ASSERT_BITS_HIGH (FD_CLOEXEC, descriptor_flags);
            roles.listening = true;
            continue;
        }
        struct sockaddr_in peer = {};
        socklen_t peer_size = sizeof (peer);
        if (getpeername (fd, reinterpret_cast<struct sockaddr *> (&peer), &peer_size) == 0) {
            if (ntohs (local.sin_port) == port_) {
                TEST_ASSERT_BITS_HIGH (FD_CLOEXEC, descriptor_flags);
                roles.accepted = true;
            } else if (ntohs (peer.sin_port) == port_) {
                TEST_ASSERT_BITS_HIGH (FD_CLOEXEC, descriptor_flags);
                roles.connecting = true;
            }
        }
    }
    return roles;
}

pid_t start_exec_child (int *stdin_fd_)
{
    int pipe_fds[2];
    TEST_ASSERT_EQUAL_INT (0, pipe (pipe_fds));
    TEST_ASSERT_EQUAL_INT (0, fcntl (pipe_fds[0], F_SETFD, FD_CLOEXEC));
    TEST_ASSERT_EQUAL_INT (0, fcntl (pipe_fds[1], F_SETFD, FD_CLOEXEC));
    int exec_fds[2];
    TEST_ASSERT_EQUAL_INT (0, pipe (exec_fds));
    TEST_ASSERT_EQUAL_INT (0, fcntl (exec_fds[0], F_SETFD, FD_CLOEXEC));
    TEST_ASSERT_EQUAL_INT (0, fcntl (exec_fds[1], F_SETFD, FD_CLOEXEC));
    const pid_t child = fork ();
    TEST_ASSERT_TRUE (child >= 0);
    if (child == 0) {
        close (pipe_fds[1]);
        if (dup2 (pipe_fds[0], STDIN_FILENO) < 0)
            _exit (126);
        close (pipe_fds[0]);
        execl (test_program_path, test_program_path, child_argument, static_cast<char *> (NULL));
        _exit (127);
    }
    close (pipe_fds[0]);
    close (exec_fds[1]);
    // The child holds every descriptor until exec closes the non-inheritable ones.
    char byte;
    TEST_ASSERT_EQUAL_INT (0, static_cast<int> (read (exec_fds[0], &byte, 1)));
    close (exec_fds[0]);
    *stdin_fd_ = pipe_fds[1];
    return child;
}

void test_posix_socket_inheritance_and_termination ()
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *server = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
    void *client = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    TEST_ASSERT_NOT_NULL (client);
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (server, "tcp://127.0.0.1:*"));
    char endpoint[MAX_SOCKET_STRING];
    size_t endpoint_size = sizeof (endpoint);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (server, ZLINK_OPT_LAST_ENDPOINT, endpoint, &endpoint_size));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (client, endpoint));
    send_string_expect_success (client, "hello", 0);
    recv_string_expect_success (server, "hello", 0);
    const unsigned short port = endpoint_port (endpoint);
    const socket_roles_t roles = find_socket_roles (port);
    TEST_ASSERT_TRUE (roles.listening);
    TEST_ASSERT_TRUE (roles.accepted);
    TEST_ASSERT_TRUE (roles.connecting);

    int child_stdin = -1;
    const pid_t child = start_exec_child (&child_stdin);
    const int zero = 0;
    zlink_set_option (client, ZLINK_OPT_LINGER, &zero, sizeof (zero));
    zlink_set_option (server, ZLINK_OPT_LINGER, &zero, sizeof (zero));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (client));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (server));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));

    const int replacement = socket (AF_INET, SOCK_STREAM, IPPROTO_TCP);
    TEST_ASSERT_TRUE (replacement >= 0);
    const int reuse = 1;
    TEST_ASSERT_EQUAL_INT (0, setsockopt (replacement, SOL_SOCKET, SO_REUSEADDR, &reuse,
                                          sizeof (reuse)));
    struct sockaddr_in address = {};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    address.sin_port = htons (port);
    TEST_ASSERT_EQUAL_INT (0, bind (replacement, reinterpret_cast<struct sockaddr *> (&address),
                                    sizeof (address)));
    TEST_ASSERT_EQUAL_INT (0, listen (replacement, 1));
    close (replacement);
    close (child_stdin);
    int status = 0;
    TEST_ASSERT_EQUAL_INT (child, waitpid (child, &status, 0));
    TEST_ASSERT_TRUE (WIFEXITED (status));
    TEST_ASSERT_EQUAL_INT (0, WEXITSTATUS (status));
}
}

#if defined ZLINK_HAVE_UDP
void test_posix_udp_socket_is_close_on_exec ()
{
    const uint8_t key[32] = {42};
    const uint64_t protocol_id = 790;
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    const zlink_stream_recv_mode_t mode = ZLINK_STREAM_RECV_MODE_PACKET;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_stream_option (stream, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof (mode)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_UDP_PRIVATE_KEY, key, sizeof (key)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_UDP_PROTOCOL_ID, &protocol_id, sizeof (protocol_id)));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (stream, "udp://127.0.0.1:*"));
    char endpoint[MAX_SOCKET_STRING];
    size_t endpoint_size = sizeof (endpoint);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (stream, ZLINK_OPT_LAST_ENDPOINT, endpoint, &endpoint_size));
    const unsigned short port = endpoint_port (endpoint);
    struct rlimit limit;
    TEST_ASSERT_EQUAL_INT (0, getrlimit (RLIMIT_NOFILE, &limit));
    bool found = false;
    const rlim_t max_fd = limit.rlim_cur < 65536 ? limit.rlim_cur : 65536;
    for (int fd = 0; static_cast<rlim_t> (fd) < max_fd; ++fd) {
        const int descriptor_flags = fcntl (fd, F_GETFD);
        if (descriptor_flags < 0)
            continue;
        int type = 0;
        socklen_t type_size = sizeof (type);
        if (getsockopt (fd, SOL_SOCKET, SO_TYPE, &type, &type_size) == 0
            && type == SOCK_DGRAM) {
            struct sockaddr_in local = {};
            socklen_t local_size = sizeof (local);
            if (getsockname (fd, reinterpret_cast<struct sockaddr *> (&local), &local_size) != 0
                || ntohs (local.sin_port) != port)
                continue;
            TEST_ASSERT_BITS_HIGH (FD_CLOEXEC, descriptor_flags);
            found = true;
        }
    }
    TEST_ASSERT_TRUE (found);
    test_context_socket_close (stream);
}
#endif
#else
void test_only_on_other_platforms ()
{
    TEST_IGNORE_MESSAGE ("handle inheritance is specific to Windows");
}
#endif

SETUP_TEARDOWN_TESTCONTEXT

int main (int argc, char **argv)
{
#if defined ZLINK_HAVE_WINDOWS
    if (argc > 1 && strcmp (argv[1], child_argument) == 0) {
        char byte;
        DWORD received;
        while (ReadFile (GetStdHandle (STD_INPUT_HANDLE), &byte, 1, &received, NULL)
               && received != 0)
            ;
        return 0;
    }
    find_inherited_handles ();
    WSADATA data;
    if (WSAStartup (MAKEWORD (2, 2), &data) != 0)
        return 1;
#else
    (void) argc;
    test_program_path = argv[0];
    if (argc > 1 && strcmp (argv[1], child_argument) == 0) {
        char byte;
        while (read (STDIN_FILENO, &byte, 1) > 0)
            ;
        return 0;
    }
#endif

    setup_test_environment ();
    UNITY_BEGIN ();
#if defined ZLINK_HAVE_WINDOWS
    RUN_TEST (test_tcp_flags);
    RUN_TEST (test_tls_flags);
    RUN_TEST (test_ws_flags);
    RUN_TEST (test_wss_flags);
#if defined ZLINK_HAVE_UDP
    RUN_TEST (test_udp_flags);
#endif
    RUN_TEST (test_tcp_termination);
    RUN_TEST (test_tls_termination);
    RUN_TEST (test_ws_termination);
    RUN_TEST (test_wss_termination);
#elif defined __unix__ || defined __APPLE__
    RUN_TEST (test_posix_socket_inheritance_and_termination);
#if defined ZLINK_HAVE_UDP
    RUN_TEST (test_posix_udp_socket_is_close_on_exec);
#endif
#else
    RUN_TEST (test_only_on_other_platforms);
#endif
    return UNITY_END ();
}
