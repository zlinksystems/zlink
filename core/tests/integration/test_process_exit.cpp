/* SPDX-License-Identifier: MPL-2.0 */

//  A process may end while its other threads still call Core. Each case runs
//  in a child process that must leave with exit code 0.
//
//  The child loads the library itself. An exit handler registered before the
//  load runs after the library's own static destructors, so the order that a
//  thread meets only by chance is made here on purpose.

#include <zlink.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

#include <dlfcn.h>
#include <errno.h>
#include <poll.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

namespace
{
struct core_t
{
    decltype (&zlink_poller_new) poller_new;
    decltype (&zlink_poller_destroy) poller_destroy;
    decltype (&zlink_poller_size) poller_size;
    decltype (&zlink_poller_add_fd) poller_add_fd;
    decltype (&zlink_poller_wait) poller_wait;
    decltype (&zlink_timer_new) timer_new;
    decltype (&zlink_timer_start) timer_start;
    decltype (&zlink_timer_recv) timer_recv;
    decltype (&zlink_timer_destroy) timer_destroy;
    decltype (&zlink_ctx_new) ctx_new;
    decltype (&zlink_ctx_term) ctx_term;
};

//  Nothing in this program has a destructor that runs at exit: the threads of
//  a child use these objects until the process is gone.
core_t core;
void *kept_poller = NULL;
int idle_pipe[2];
int start_pipe[2];
int result_pipe[2];

template <typename Function> void load_symbol (void *library_, const char *name_, Function *out_)
{
    *out_ = reinterpret_cast<Function> (dlsym (library_, name_));
    if (!*out_) {
        fprintf (stderr, "%s: %s\n", name_, dlerror ());
        _exit (2);
    }
}

void load_core (const char *path_)
{
    void *const library = dlopen (path_, RTLD_NOW | RTLD_LOCAL);
    if (!library) {
        fprintf (stderr, "%s\n", dlerror ());
        _exit (2);
    }
    load_symbol (library, "zlink_poller_new", &core.poller_new);
    load_symbol (library, "zlink_poller_destroy", &core.poller_destroy);
    load_symbol (library, "zlink_poller_size", &core.poller_size);
    load_symbol (library, "zlink_poller_add_fd", &core.poller_add_fd);
    load_symbol (library, "zlink_poller_wait", &core.poller_wait);
    load_symbol (library, "zlink_timer_new", &core.timer_new);
    load_symbol (library, "zlink_timer_start", &core.timer_start);
    load_symbol (library, "zlink_timer_recv", &core.timer_recv);
    load_symbol (library, "zlink_timer_destroy", &core.timer_destroy);
    load_symbol (library, "zlink_ctx_new", &core.ctx_new);
    load_symbol (library, "zlink_ctx_term", &core.ctx_term);
}

bool use_poller ()
{
    zlink_config_result_t error = ZLINK_CONFIG_OK;
    if (core.poller_size (kept_poller, &error) != 0 || error != ZLINK_CONFIG_OK)
        return false;
    void *poller = core.poller_new ();
    if (!poller || core.poller_add_fd (poller, idle_pipe[0], NULL, ZLINK_POLLIN) != ZLINK_CONFIG_OK)
        return false;
    zlink_poller_event_t event;
    return core.poller_wait (poller, &event, 1, 0, &error) == 0 && error == ZLINK_CONFIG_OK
           && core.poller_destroy (&poller) == ZLINK_CLOSE_OK;
}

bool use_timer ()
{
    void *timer = core.timer_new ();
    uint64_t fired = 0;
    return timer && core.timer_start (timer, 1000, 1) == ZLINK_CONFIG_OK
           && core.timer_recv (timer, &fired) == ZLINK_RECV_OK
           && core.timer_destroy (&timer) == ZLINK_CLOSE_OK;
}

bool use_context ()
{
    void *const ctx = core.ctx_new ();
    return ctx && core.ctx_term (ctx) == ZLINK_CLOSE_OK;
}

typedef bool (*use_fn) ();
struct user_t
{
    const char *name;
    use_fn use;
};
const user_t users[] = {
  {"poller", use_poller}, {"timer", use_timer}, {"context", use_context}};
const size_t user_count = sizeof (users) / sizeof (users[0]);

bool read_byte (int fd_, char *out_)
{
    ssize_t rc;
    do {
        rc = read (fd_, out_, 1);
    } while (rc == -1 && errno == EINTR);
    return rc == 1;
}

//  Runs after the library's static destructors. Lets the waiting thread go on
//  and holds the exit until it has used the library.
void run_waiting_thread ()
{
    char result = 0;
    pollfd item = {result_pipe[0], POLLIN, 0};
    if (write (start_pipe[1], "s", 1) != 1 || poll (&item, 1, 5000) != 1
        || !read_byte (result_pipe[0], &result) || result != 'y') {
        fprintf (stderr, "%s\n", result == 'n' ? "a call failed" : "a call did not return");
        _exit (1);
    }
}

void use_after_static_destructors (const char *library_, use_fn use_)
{
    if (atexit (run_waiting_thread) != 0)
        _exit (2);
    load_core (library_);
    kept_poller = core.poller_new ();
    std::thread ([use_] () {
        char start;
        if (!read_byte (start_pipe[0], &start))
            _exit (2);
        const char result = use_ () ? 'y' : 'n';
        if (write (result_pipe[1], &result, 1) != 1)
            _exit (2);
    }).detach ();
    exit (0);
}

void use_during_exit (const char *library_)
{
    static std::atomic<size_t> running (0);
    load_core (library_);
    kept_poller = core.poller_new ();
    for (size_t i = 0; i != user_count; ++i)
        std::thread ([i] () {
            for (bool first = true;; first = false) {
                if (!users[i].use ()) {
                    fprintf (stderr, "%s: a call failed\n", users[i].name);
                    _exit (1);
                }
                if (first)
                    running.fetch_add (1);
            }
        }).detach ();
    while (running.load () != user_count)
        std::this_thread::yield ();
    exit (0);
}

//  Returns true when the child left with exit code 0.
template <typename Child> bool run_child (const char *name_, Child child_)
{
    fflush (NULL);
    const pid_t pid = fork ();
    if (pid == 0) {
        //  A call that never returns ends the child with a signal.
        alarm (20);
        if (pipe (idle_pipe) != 0 || pipe (start_pipe) != 0 || pipe (result_pipe) != 0)
            _exit (2);
        child_ ();
        _exit (2);
    }
    int status = 0;
    pid_t waited;
    do {
        waited = waitpid (pid, &status, 0);
    } while (waited == -1 && errno == EINTR);
    if (pid > 0 && waited == pid && WIFEXITED (status) && WEXITSTATUS (status) == 0)
        return true;
    if (pid > 0 && waited == pid && WIFSIGNALED (status))
        printf ("%s: signal %d\n", name_, WTERMSIG (status));
    else
        printf ("%s: status 0x%x\n", name_, status);
    return false;
}
}

int main (int argc_, char **argv_)
{
    if (argc_ != 3) {
        fprintf (stderr, "usage: %s <library> <repeats>\n", argv_[0]);
        return 2;
    }
    const char *const library = argv_[1];
    int failed = 0;
    for (size_t i = 0; i != user_count; ++i) {
        const use_fn use = users[i].use;
        failed += !run_child (users[i].name,
                              [=] () { use_after_static_destructors (library, use); });
    }
    printf ("after static destructors: %d of %d failed\n", failed, static_cast<int> (user_count));

    const int repeats = atoi (argv_[2]);
    int failed_repeats = 0;
    for (int i = 0; i != repeats; ++i)
        failed_repeats += !run_child ("during exit", [=] () { use_during_exit (library); });
    printf ("during exit: %d of %d failed\n", failed_repeats, repeats);
    return failed + failed_repeats == 0 ? 0 : 1;
}
