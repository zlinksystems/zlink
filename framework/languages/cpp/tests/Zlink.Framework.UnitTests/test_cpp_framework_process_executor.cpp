/* SPDX-License-Identifier: Elastic-2.0 */
#include <string_view>

extern "C" int run_process_executor (const char *name, bool hosted);

int main (int argc, char **argv)
{
    if (argc != 3)
        return 2;
    return run_process_executor (argv[1], std::string_view (argv[2]) == "host");
}
