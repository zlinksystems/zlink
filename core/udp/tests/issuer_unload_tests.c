/* SPDX-License-Identifier: MPL-2.0 */
/* A thread that issued a token ends normally after the application has unloaded the issuer.
 * Usage: udp_issuer_unload_tests <path of the shared issuer>
 *
 * Run this against an issuer that links OpenSSL dynamically. On Windows a static OpenSSL keeps
 * the library that contains it loaded, so the test then passes whatever the issuer does. */
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#ifdef _WIN32
#include <windows.h>
#else
#include <dlfcn.h>
#include <pthread.h>
#endif

#define TOKEN_BYTES 2048 /* ZLINK_UDP_CONNECT_TOKEN_BYTES */

/* zlink_udp_issue_connect_token of zlink_udp_issuer.h, whose declaration would link the issuer. */
typedef int32_t (*issue_fn)(uint64_t, uint64_t, const char *const *, size_t, const uint8_t *, size_t,
                            uint32_t, const uint8_t *, size_t, uint8_t *, size_t, size_t *);

static issue_fn issue_token;
static int issued;

static void issue_one(void)
{
    static const uint8_t key[32] = { 1 };
    static uint8_t token[TOKEN_BYTES];
    const char *spots[1] = { "127.0.0.1:40000" };
    size_t size = 0;
    issued = issue_token(1, 2, spots, 1, NULL, 0, 30, key, sizeof key, token, sizeof token, &size) == 0
             && size == sizeof token;
}

#ifdef _WIN32
static HANDLE token_issued, library_unloaded;

static DWORD WINAPI issuing_thread(LPVOID unused)
{
    (void)unused;
    issue_one();
    SetEvent(token_issued);
    WaitForSingleObject(library_unloaded, INFINITE);
    return 0;
}

static int run(const char *path)
{
    HMODULE library = LoadLibraryA(path);
    HANDLE thread;
    if (!library) return 2;
    issue_token = (issue_fn)(void *)GetProcAddress(library, "zlink_udp_issue_connect_token");
    token_issued = CreateEventA(NULL, TRUE, FALSE, NULL);
    library_unloaded = CreateEventA(NULL, TRUE, FALSE, NULL);
    if (!issue_token || !token_issued || !library_unloaded) return 3;
    thread = CreateThread(NULL, 0, issuing_thread, NULL, 0, NULL);
    if (!thread) return 4;
    WaitForSingleObject(token_issued, INFINITE);
    if (!issued || !FreeLibrary(library)) return 5;
    SetEvent(library_unloaded);
    return WaitForSingleObject(thread, INFINITE) == WAIT_OBJECT_0 ? 0 : 6;
}
#else
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
static int token_issued, library_unloaded;

static void set(int *flag)
{
    pthread_mutex_lock(&mutex);
    *flag = 1;
    pthread_cond_broadcast(&changed);
    pthread_mutex_unlock(&mutex);
}

static void wait_for(const int *flag)
{
    pthread_mutex_lock(&mutex);
    while (!*flag) pthread_cond_wait(&changed, &mutex);
    pthread_mutex_unlock(&mutex);
}

static void *issuing_thread(void *unused)
{
    (void)unused;
    issue_one();
    set(&token_issued);
    wait_for(&library_unloaded);
    return NULL;
}

static int run(const char *path)
{
    void *library = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    pthread_t thread;
    if (!library) return 2;
    issue_token = (issue_fn)dlsym(library, "zlink_udp_issue_connect_token");
    if (!issue_token) return 3;
    if (pthread_create(&thread, NULL, issuing_thread, NULL) != 0) return 4;
    wait_for(&token_issued);
    if (!issued || dlclose(library) != 0) return 5;
    set(&library_unloaded);
    return pthread_join(thread, NULL) == 0 ? 0 : 6;
}
#endif

int main(int argc, char **argv)
{
    const int result = argc == 2 ? run(argv[1]) : 1;
    if (result != 0) fprintf(stderr, "issuer unload test failed at step %d\n", result);
    return result;
}
