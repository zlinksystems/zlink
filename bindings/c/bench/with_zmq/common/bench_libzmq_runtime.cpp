#include <zmq.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dlfcn.h>

namespace
{

struct runtime_check_t
{
    runtime_check_t ()
    {
        Dl_info library = {};
        if (!dladdr (reinterpret_cast<const void *> (&zmq_version), &library)) {
            std::fputs ("Cannot locate the loaded libzmq\n", stderr);
            std::exit (1);
        }
        char *path = realpath (library.dli_fname, nullptr);
        if (!path || std::strcmp (path, BENCH_LIBZMQ_PATH) != 0) {
            std::fprintf (stderr, "Loaded libzmq %s, expected %s\n",
                          library.dli_fname, BENCH_LIBZMQ_PATH);
            std::free (path);
            std::exit (1);
        }
        std::printf ("LIBZMQ_RUNTIME,%s,ws=%d\n", path, zmq_has ("ws"));
        std::fflush (stdout);
        std::free (path);
    }
};

const runtime_check_t runtime_check;

} // namespace
