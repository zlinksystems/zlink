/* SPDX-License-Identifier: Elastic-2.0 */
#include <string_view>
#include <iostream>
#include <syncstream>

extern "C" int run_process_executor (const char *name, bool hosted);

int main (int argc, char **argv)
{
    if (argc != 3)
        return 2;
    std::osyncstream (std::cout) << "start" << std::endl;
    auto rc = run_process_executor (argv[1], std::string_view (argv[2]) == "host");
    std::cout << "complete\n";
    return rc;
}
