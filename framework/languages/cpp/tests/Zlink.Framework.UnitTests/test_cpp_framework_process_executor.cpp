/* SPDX-License-Identifier: Elastic-2.0 */
#include <string_view>
#include <iostream>
#include <syncstream>
#include <windows.h>
#include <cstdio>
#include <cstdlib>

extern "C" int run_process_executor (const char *name, bool hosted);

int main (int argc, char **argv)
{
    if (argc != 3)
        return 2;
    std::osyncstream (std::cout) << "start" << std::endl;
    std::atexit ([] {
        const char *text = std::cout.good () && !std::ferror (stdout) ? "ok" : "bad";
        DWORD bytes;
        WriteFile (GetStdHandle (STD_ERROR_HANDLE), text, (DWORD)strlen(text), &bytes, nullptr);
    });
#ifdef PLAIN
    auto rc = 0;
#else
    auto rc = run_process_executor (argv[1], std::string_view (argv[2]) == "host");
#endif
    std::cout << "complete\n";
    return rc;
}
