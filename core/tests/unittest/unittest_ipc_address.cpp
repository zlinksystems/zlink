/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil.hpp"

#include "platform.hpp"
#include "transports/ipc/ipc_address.hpp"
#include "utils/ip.hpp"

#include <unity.h>

void setUp ()
{
}

void tearDown ()
{
}

#if defined ZLINK_HAVE_IPC

#include <cstddef>
#include <cstring>
#include <string>

#if !defined ZLINK_HAVE_WINDOWS
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

void test_default_ipc_address_has_no_string ()
{
    zlink::ipc_address_t address;
    std::string text = "unchanged";

    TEST_ASSERT_EQUAL_INT (-1, address.to_string (text));
    TEST_ASSERT_TRUE (text.empty ());
    TEST_ASSERT_EQUAL_UINT (0, (unsigned int) address.addrlen ());
}

void test_resolve_round_trips_path ()
{
    zlink::ipc_address_t address;
    std::string text;

    TEST_ASSERT_EQUAL_INT (0, address.resolve ("/tmp/zlink-ipc-address-test"));
    TEST_ASSERT_EQUAL_INT (0, address.to_string (text));
    TEST_ASSERT_EQUAL_STRING ("ipc:///tmp/zlink-ipc-address-test", text.c_str ());
}

void test_resolve_round_trips_abstract_path ()
{
    zlink::ipc_address_t address;
    std::string text;

    TEST_ASSERT_EQUAL_INT (0, address.resolve ("@zlink-ipc-address-test"));
    TEST_ASSERT_EQUAL_INT (0, address.to_string (text));
    TEST_ASSERT_EQUAL_STRING ("ipc://@zlink-ipc-address-test", text.c_str ());
}

void test_sockaddr_with_no_path_returns_prefix_only ()
{
    sockaddr_un raw;
    std::memset (&raw, 0, sizeof raw);
    raw.sun_family = AF_UNIX;

    zlink::ipc_address_t address (reinterpret_cast<const sockaddr *> (&raw),
                                  static_cast<socklen_t> (offsetof (sockaddr_un, sun_path)));
    std::string text;

    TEST_ASSERT_EQUAL_INT (0, address.to_string (text));
    TEST_ASSERT_EQUAL_STRING ("ipc://", text.c_str ());
}

void test_sockaddr_length_is_clamped_to_storage ()
{
    sockaddr_un raw;
    std::memset (&raw, 0, sizeof raw);
    raw.sun_family = AF_UNIX;
    std::memset (raw.sun_path, 'x', sizeof raw.sun_path);

    zlink::ipc_address_t address (reinterpret_cast<const sockaddr *> (&raw),
                                  static_cast<socklen_t> (sizeof raw + 32));
    std::string text;

    TEST_ASSERT_EQUAL_INT (0, address.to_string (text));
    TEST_ASSERT_EQUAL_UINT (sizeof ("ipc://") - 1 + sizeof raw.sun_path,
                            (unsigned int) text.size ());
}

void test_short_abstract_sockaddr_does_not_read_past_addrlen ()
{
    sockaddr_un raw;
    std::memset (&raw, 0, sizeof raw);
    raw.sun_family = AF_UNIX;
    raw.sun_path[1] = 'a';

    zlink::ipc_address_t address (reinterpret_cast<const sockaddr *> (&raw),
                                  static_cast<socklen_t> (offsetof (sockaddr_un, sun_path) + 1));
    std::string text;

    TEST_ASSERT_EQUAL_INT (0, address.to_string (text));
    TEST_ASSERT_EQUAL_STRING ("ipc://", text.c_str ());
}

void test_abstract_sockaddr_keeps_at_prefix_when_path_is_present ()
{
    sockaddr_un raw;
    std::memset (&raw, 0, sizeof raw);
    raw.sun_family = AF_UNIX;
    raw.sun_path[1] = 'a';

    zlink::ipc_address_t address (reinterpret_cast<const sockaddr *> (&raw),
                                  static_cast<socklen_t> (offsetof (sockaddr_un, sun_path) + 2));
    std::string text;

    TEST_ASSERT_EQUAL_INT (0, address.to_string (text));
    TEST_ASSERT_EQUAL_STRING ("ipc://@a", text.c_str ());
}

#if !defined ZLINK_HAVE_WINDOWS

//  Enters a new empty directory with no temporary directory configured, so
//  that a wildcard bind falls back to ./tmp. Leaves both as they were.
class empty_working_directory_t
{
  public:
    empty_working_directory_t () : _previous (open (".", O_RDONLY))
    {
        for (int i = 0; i < 3; ++i) {
            const char *const value = getenv (name (i));
            _was_set[i] = value != NULL;
            if (value)
                _values[i] = value;
            unsetenv (name (i));
        }
        char path[] = "/tmp/zlink-ipc-local-tmp-XXXXXX";
        _entered = _previous >= 0 && mkdtemp (path) != NULL && chdir (path) == 0;
        _path = path;
    }

    ~empty_working_directory_t ()
    {
        if (_entered && fchdir (_previous) == 0)
            rmdir (_path.c_str ());
        if (_previous >= 0)
            close (_previous);
        for (int i = 0; i < 3; ++i)
            if (_was_set[i])
                setenv (name (i), _values[i].c_str (), 1);
    }

    bool entered () const { return _entered; }

  private:
    static const char *name (int index_)
    {
        static const char *const names[] = {"TMPDIR", "TEMPDIR", "TMP"};
        return names[index_];
    }

    int _previous;
    bool _entered;
    std::string _path;
    bool _was_set[3];
    std::string _values[3];
};

//  Several processes create the first wildcard address of one directory at the
//  same moment. Returns how many failed, or -1 when the round could not run.
static int failures_of_simultaneous_first_use ()
{
    enum
    {
        processes = 4
    };
    int gate[2];
    if (pipe (gate) != 0)
        return -1;

    pid_t children[processes];
    int started = 0;
    for (; started < processes; ++started) {
        children[started] = fork ();
        if (children[started] < 0)
            break;
        if (children[started] == 0) {
            close (gate[1]);
            char ignored;
            const ssize_t end = read (gate[0], &ignored, 1);
            std::string directory;
            std::string file;
            const int rc = zlink::create_ipc_wildcard_address (directory, file);
            if (rc == 0)
                rmdir (directory.c_str ());
            _exit (end == 0 && rc == 0 ? 0 : 1);
        }
    }
    close (gate[0]);
    close (gate[1]);

    int failures = 0;
    for (int i = 0; i < started; ++i) {
        int status = 0;
        if (waitpid (children[i], &status, 0) != children[i] || !WIFEXITED (status)
            || WEXITSTATUS (status) != 0)
            ++failures;
    }
    return started == processes ? failures : -1;
}

void test_processes_can_create_the_local_directory_together ()
{
    int failed = 0;
    int removed = 0;
    bool entered;
    const int rounds = 20;
    {
        empty_working_directory_t directory;
        entered = directory.entered ();
        for (int i = 0; entered && i < rounds; ++i) {
            const int failures = failures_of_simultaneous_first_use ();
            failed += failures != 0;
            removed += rmdir ("tmp") == 0;
        }
    }
    TEST_ASSERT_TRUE (entered);
    TEST_ASSERT_EQUAL_INT (0, failed);
    TEST_ASSERT_EQUAL_INT (rounds, removed);
}

void test_local_name_that_is_a_file_is_not_a_directory ()
{
    bool entered;
    int rc = 0;
    int error = 0;
    {
        empty_working_directory_t directory;
        entered = directory.entered ();
        if (entered) {
            close (open ("tmp", O_CREAT | O_WRONLY, 0600));
            std::string path;
            std::string file;
            errno = 0;
            rc = zlink::create_ipc_wildcard_address (path, file);
            error = errno;
            unlink ("tmp");
        }
    }
    TEST_ASSERT_TRUE (entered);
    TEST_ASSERT_EQUAL_INT (-1, rc);
    TEST_ASSERT_EQUAL_INT (ENOTDIR, error);
}

#endif

#endif

int main (void)
{
    UNITY_BEGIN ();

    setup_test_environment ();

#if defined ZLINK_HAVE_IPC
    RUN_TEST (test_default_ipc_address_has_no_string);
    RUN_TEST (test_resolve_round_trips_path);
    RUN_TEST (test_resolve_round_trips_abstract_path);
    RUN_TEST (test_sockaddr_with_no_path_returns_prefix_only);
    RUN_TEST (test_sockaddr_length_is_clamped_to_storage);
    RUN_TEST (test_short_abstract_sockaddr_does_not_read_past_addrlen);
    RUN_TEST (test_abstract_sockaddr_keeps_at_prefix_when_path_is_present);
#if !defined ZLINK_HAVE_WINDOWS
    RUN_TEST (test_processes_can_create_the_local_directory_together);
    RUN_TEST (test_local_name_that_is_a_file_is_not_a_directory);
#endif
#endif

    return UNITY_END ();
}
