/* SPDX-License-Identifier: MPL-2.0 */
#include <stdio.h>
#include <unistd.h>

int zlink_quic_client_test_main(int argc, char **argv);
int zlink_quic_platform_test_main(int argc, char **argv);
int zlink_quic_client_dns_test_main(int argc, char **argv);

int main(void)
{
    setvbuf(stdout, NULL, _IOLBF, 0);
    int failed = 0;
#define QUIC_CASE(name, entry, seconds, argument) do { \
    char executable[] = #entry; \
    char option[] = argument; \
    char *argv[] = {executable, option[0] ? option : NULL, NULL}; \
    puts("QUIC BEGIN " #name); \
    alarm(seconds); \
    int result = entry(option[0] ? 2 : 1, argv); \
    alarm(0); \
    puts(result == 0 ? "QUIC PASS " #name : "QUIC FAIL " #name); \
    failed |= result != 0; \
} while (0);
#include "quic_simulator_cases.inc"
#undef QUIC_CASE
    if (!failed)
        puts("QUIC SUITE COMPLETE");
    return failed;
}
