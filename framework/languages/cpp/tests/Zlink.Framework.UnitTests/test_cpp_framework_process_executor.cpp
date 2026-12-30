/* SPDX-License-Identifier: Elastic-2.0 */
#include <string_view>
#include <iostream>
#include <syncstream>
#include <windows.h>
#include <cstdio>
#include <cstdlib>
#include <cerrno>

static bool direct;

extern "C" int run_process_executor (const char *name, bool hosted);

int main (int argc, char **argv)
{
    if (argc != 4)
        return 2;
    direct = std::string_view (argv[3]) == "direct";
    std::osyncstream (std::cout) << "start" << std::endl;
    if (std::atexit ([] {
        HANDLE output = GetStdHandle (STD_OUTPUT_HANDLE);
        const auto ok = std::cout.good () && !std::ferror (stdout);
        errno = 0;
        SetLastError (0);
        const int result = direct ? std::fflush (stdout) : -2;
        const DWORD error = GetLastError ();
        const int code = errno;
        LARGE_INTEGER size{};
        if (!GetFileSizeEx (output, &size)) size.QuadPart = -1;
        char text[192];
        int n = std::snprintf (text, sizeof text,
          "mode=%s good=%d result=%d errno=%d error=%lu size=%lld ferror=%d",
          direct ? "direct" : "normal", int(ok), result, code, error, size.QuadPart,
          std::ferror (stdout));
        DWORD bytes = 0;
        WriteFile (GetStdHandle (STD_ERROR_HANDLE), text, DWORD(n), &bytes, nullptr);
    }) != 0) return 3;
    if (!LoadLibraryW (L"sequence_guard.dll")) return 4;
    HMODULE fixture = LoadLibraryW (L"zlink_process_executor_fixture.dll");
    if (!fixture) return 5;
    auto invoke = reinterpret_cast<decltype (&run_process_executor)> (
      GetProcAddress (fixture, "run_process_executor"));
    if (!invoke) return 6;
    auto rc = invoke (argv[1], false);
    std::cout << "complete\n";
    return rc;
}
