#include <zmq.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dlfcn.h>
#include <memory>
#include <string>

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
        using path_ptr = std::unique_ptr<char, decltype (&std::free)>;
        std::string expected = BENCH_LIBZMQ_PATH;
        if (const char *directory = std::getenv ("BENCH_LIBZMQ_LIB_DIR")) {
            if (*directory != '\0')
                expected = directory + expected.substr (expected.find_last_of ('/'));
        }
        const path_ptr reference (realpath (expected.c_str (), nullptr), &std::free);
        const path_ptr loaded (realpath (library.dli_fname, nullptr), &std::free);
        if (!loaded || !reference || std::strcmp (loaded.get (), reference.get ()) != 0) {
            std::fprintf (stderr, "Loaded libzmq %s, expected %s\n", library.dli_fname,
                          expected.c_str ());
            std::exit (1);
        }
        std::printf ("LIBZMQ_RUNTIME,%s\n", loaded.get ());
        std::fflush (stdout);
    }
};

const runtime_check_t runtime_check;

} // namespace
