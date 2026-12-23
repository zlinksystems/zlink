/* calls.c: LD_PRELOAD counter of allocations and mutex locks for the whole process, printed at exit. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>

static atomic_ulong allocations, bytes, locks;
extern void *__libc_malloc (size_t);
extern void *__libc_calloc (size_t, size_t);
extern void *__libc_realloc (void *, size_t);
extern void *__libc_memalign (size_t, size_t);

static void count (size_t size)
{
    atomic_fetch_add_explicit (&allocations, 1, memory_order_relaxed);
    atomic_fetch_add_explicit (&bytes, size, memory_order_relaxed);
}
void *malloc (size_t size) { count (size); return __libc_malloc (size); }
void *calloc (size_t n, size_t size) { count (n * size); return __libc_calloc (n, size); }
void *realloc (void *p, size_t size) { count (size); return __libc_realloc (p, size); }
void *aligned_alloc (size_t align, size_t size) { count (size); return __libc_memalign (align, size); }
int pthread_mutex_lock (pthread_mutex_t *mutex)
{
    static _Atomic (int (*) (pthread_mutex_t *)) real;
    int (*lock) (pthread_mutex_t *) = atomic_load_explicit (&real, memory_order_acquire);
    if (!lock) {
        lock = (int (*) (pthread_mutex_t *)) dlsym (RTLD_NEXT, "pthread_mutex_lock");
        atomic_store_explicit (&real, lock, memory_order_release);
    }
    atomic_fetch_add_explicit (&locks, 1, memory_order_relaxed);
    return lock (mutex);
}
__attribute__ ((destructor)) static void report (void)
{
    const char *path = getenv ("CALLS_OUT");
    FILE *out = path ? fopen (path, "w") : NULL;
    if (!out)
        return;
    unsigned long a = atomic_load (&allocations), b = atomic_load (&bytes), l = atomic_load (&locks);
    fprintf (out, "%lu %lu %lu\n", a, b, l);
    fclose (out);
}
