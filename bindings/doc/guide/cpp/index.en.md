---
title: "C++ Binding Guide"
---

<!-- bindings-nav:start -->
[Guide list](../README.en.md) | [Previous: .NET](../dotnet/index.en.md) | [Next: Java](../java/index.en.md)
<!-- bindings-nav:end -->

# C++ Binding Guide (`zlink::`)

> **Contract-owning document for this chapter** — the [C++ bindings spec](../../spec/cpp/README.en.md)
> covers it. This chapter shows that contract as working sample code.

A binding that wraps the C core in RAII (not header-only — compiled and linked).
Explains how to use zlink in C++ through working sample code.
See the [core guide](../../../../core/doc/guide/01-overview.en.md) for
the deeper messaging concepts.

---

## Installation

The C++ binding is used as the CMake package `zlink_cpp`. Download the prebuilt
Core archive and the binding source archive from
[GitHub Releases](https://github.com/zlinksystems/zlink/releases), then build and
install the binding once.

**1. Install the tools and the OpenSSL 3 development package.** The Core CMake
package looks for OpenSSL 3 or later. Without it, configure fails with
`No zlink core runtime found for this platform`.

```bash
# Ubuntu, Debian
sudo apt-get update
sudo apt-get install -y build-essential cmake curl libssl-dev
```

```bash
# macOS
brew install cmake openssl@3
export OPENSSL_ROOT_DIR="$(brew --prefix openssl@3)"
```

Windows also needs the headers and libraries of OpenSSL 3 or later. If CMake
doesn't find them, set the environment variable `OPENSSL_ROOT_DIR` to the
installation path.

**2. Download and extract both archives in the application folder.** The binding
accepts only the Core version listed with it below.

```bash
curl -fLO https://github.com/zlinksystems/zlink/releases/download/core/v1.34.3/libzlink-linux-x64.tar.gz
curl -fLO https://github.com/zlinksystems/zlink/releases/download/cpp/v1.34.3/zlink-cpp-1.34.3.tar.gz
tar -xzf libzlink-linux-x64.tar.gz
tar -xzf zlink-cpp-1.34.3.tar.gz
```

On another platform, replace every `linux-x64` in this section with
`linux-arm64`, `macos-arm64`, or `windows-x64`. In Windows PowerShell, run
`curl.exe` instead of `curl`.

**3. Build the binding and install it into the `zlink-cpp` folder.**

```bash
cmake -S zlink-cpp-1.34.3 -B build-zlink-cpp -DCMAKE_BUILD_TYPE=Release "-DCMAKE_PREFIX_PATH=$PWD/libzlink-linux-x64" "-DCMAKE_INSTALL_PREFIX=$PWD/zlink-cpp"
cmake --build build-zlink-cpp --config Release
cmake --install build-zlink-cpp --config Release
```

**4. Find and link `zlink_cpp` in the application's `CMakeLists.txt`.**

```cmake
cmake_minimum_required(VERSION 3.21)
project(my_app CXX)

find_package(zlink_cpp CONFIG REQUIRED)

add_executable(my_app main.cpp)
target_link_libraries(my_app PRIVATE zlink::cpp)

if(WIN32)
  # Copy zlink.dll and the OpenSSL DLLs beside the executable.
  add_custom_command(TARGET my_app POST_BUILD
    COMMAND ${CMAKE_COMMAND} -E copy_if_different
      $<TARGET_RUNTIME_DLLS:my_app> $<TARGET_FILE_DIR:my_app>
    COMMAND_EXPAND_LISTS)
endif()
```

**5. Point `CMAKE_PREFIX_PATH` at both the installed binding and Core, and build
the application.**

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release "-DCMAKE_PREFIX_PATH=$PWD/zlink-cpp;$PWD/libzlink-linux-x64"
cmake --build build --config Release
```

- **C++20** or later (uses coroutines, concepts), and **CMake 3.21** or later.
- Linux needs glibc 2.34 or later and the libstdc++ of GCC 12 or later. macOS
  needs version 15 or later.

```cpp
#include <zlink.hpp>   // the whole public API
```

---

## 5-Minute Example

```cpp
#include <zlink.hpp>

// Server
zlink::context_t ctx;
zlink::pair_socket_t server (ctx);
server.bind ("tcp://127.0.0.1:5555");

zlink::received_t inbound;
server.recv (inbound);
std::printf ("%s\n", inbound.parts ()[0].to_string ().c_str ()); // PING
inbound.close ();

zlink::message_t ack = zlink::message_t::from ("ACK");
server.send ().message (ack).submit ();
```

```cpp
// Client
zlink::context_t ctx;
zlink::pair_socket_t client (ctx);
client.connect ("tcp://127.0.0.1:5555");

zlink::message_t ping = zlink::message_t::from ("PING");
client.send ().message (ping).submit ();

zlink::received_t inbound;
client.recv (inbound);
std::printf ("%s\n", inbound.parts ()[0].to_string ().c_str ()); // ACK
inbound.close ();
```

---

## Core Types

### Context

`context_t` is RAII-managed. It shuts down automatically in the destructor.

```cpp
{
    zlink::context_t ctx;
    zlink::pair_socket_t socket (ctx);
    // ...
} // destroying ctx interrupts blocking operations on child sockets
```

### Message

`message_t` owns a single payload frame. Passing it to `send` moves ownership,
and it's invalid to use afterward.

```cpp
// build from a string
zlink::message_t msg = zlink::message_t::from ("payload");

// build from bytes
std::vector<uint8_t> bytes = {0x01, 0x02};
zlink::message_t msg = zlink::message_t::from (bytes);

// pre-sized empty frame
zlink::message_t msg = zlink::message_t::allocate (256);
std::memcpy (msg.data (), src, 256);

// send — msg is moved here
socket.send ().message (msg).submit ();
// msg is invalid after send — don't reuse it
```

HWM-managed sends provide both synchronous and asynchronous terminals. On a
plain thread, use `submit()`, which follows Core's blocking admission path. In a
coroutine, `co_await` the `async()` terminal, which uses DONTWAIT and completes
from the socket completion queue.

```cpp
socket.send ().message (msg).submit (); // sync; blocks until HWM admission by default
co_await socket.send ().message (msg).async (); // async; does not block the caller thread
```

Request uses the same two terminal styles: `submit()` blocks until the reply,
while `async()` returns an awaitable completed from the socket completion queue.
The reply is returned by that terminal; it is not DATA received separately.

Core keeps no payload before admission. When a submit returns `BACKPRESSURED` with a
wait token, the binding keeps the payload and resubmits the same operation after
WRITABLE, so do not add a caller retry queue or resubmit the same payload.
`ZLINK_OPT_PENDING_MAX_MSGS/BYTES` only store the value set for ABI compatibility
and limit no pending work. Completion means local admission, not peer delivery or
an application acknowledgement.

The binding sets no separate cap on the total state that asynchronous submissions
retain. Submissions in flight are bounded by Core's per-socket completion reservation;
when it is full, a new submission fails at once without waiting. Results that finished
in Core but are not yet taken (`async_result_t`) and completions waiting for slow
follow-up work do not count against that bound and stay in memory until consumed or
dropped. If you need a memory bound, pace submissions by waiting for the previous
submission's admission (`admitted`). Contract: [Submit result
projection](../../spec/README.en.md#submit-result-projection).

Destroying an unconsumed `async_result_t` detaches only the caller waiter. Before
Core submit, abandon the language operation without calling Core; after a
successful submit, Core may still admit it and the socket owner drains its late
completion. STREAM must select `stream_recv_mode_t::raw` or `packet` before
bind/connect and then use `recv()` or `recv_packet()` respectively.

If a public poller owns `poll_event_t::completion` for a socket, keep another
thread calling `wait()` while any blocking request or awaitable is outstanding.
The wait drains native completions and settles or cleans their binding state;
calling a blocking terminal between waits on that same thread can stall it.

Reading a received message:

```cpp
const zlink::message_t &part = inbound.parts ()[0];
std::string text = part.to_string ();              // copies into a string
std::span<const std::byte> bytes = part.bytes ();  // view (valid only while the message lives)
size_t size = part.size ();
```

### received_t — the receive envelope

```cpp
zlink::received_t inbound;
int rc = socket.recv (inbound);   // 0 = success
// or with flags
socket.recv (inbound, zlink::recv_flags_t::none);

auto parts = inbound.parts ();                              // const vector
auto rid = inbound.routing_id ();                          // optional<routing_id_t>
auto token = inbound.reply_token ();                       // optional<reply_token_t>

inbound.close ();   // explicit release (or via destructor)
```

### Routing ID

```cpp
auto rid = zlink::routing_id_t::from (
    reinterpret_cast<const uint8_t*> (text.data ()), text.size ());
socket.set_routing_id (rid);
```

---

## Ownership And Lifetime

| Situation | Rule |
|------|------|
| `submit()` succeeds | `message_t` is moved — invalid to use afterward |
| `async()` | operation owns the moved message while Core completion is pending |
| `submit()` other failure | throws (`submit_error_t`), message ownership retained |
| `recv()` | receives in place into `received_t&`, released via `close()` or destructor |
| Async request | owns the reply `std::vector<message_t>`, auto-released when the vector is destroyed |

```cpp
try {
    zlink::message_t msg = zlink::message_t::from ("data");
    socket.send ().message (msg).submit ();  // msg is moved on success
} catch (const zlink::submit_error_t &e) {
    // handle send failure
}
```

### Share / Move / Clone (Copy / Move / Clone)

Three explicit payload operations, with the same name and meaning across every binding,
mapping 1:1 to the Core C API (`zlink_msg_copy`/`zlink_msg_move`).

| Operation | Signature | Meaning | When |
|------|----------|------|------|
| `copy()` | `message_t copy() const` | **ref-count share** — new value pointing at the same buffer, original stays valid | keep the same payload while still using the original |
| `move(dest)` | `void move(message_t& dest)` | **ownership transfer** — hands off to `dest`, caller left empty | re-send a received message with no copy (relay/echo) |
| `clone()` | `message_t clone() const` | **deep copy** — independent buffer | mutate the duplicate independently |

```cpp
// Copy: a new handle sharing the same buffer; each is closed separately (refcount).
zlink::message_t shared = msg.copy ();
socket.send ().message (shared).submit ();   // shared is moved
// msg is still valid

// Move: echo a received message with no copy (most efficient)
zlink::message_t out;
received_part.move (out);                     // received_part becomes empty
socket.send (routing_id).message (out).submit ();

// Clone: independent duplicate to mutate
zlink::message_t dup = msg.clone ();
```

`copy()` does not guarantee mutation isolation (shared buffer) — use `clone()` when you
need an independently mutable payload.

---

## Error Handling

The C++ binding throws per-operation exceptions that inherit from
`zlink::binding_error_t`.

```cpp
try {
    zlink::message_t msg = zlink::message_t::from ("data");
    socket.send ().message (msg).submit ();
} catch (const zlink::submit_error_t &e) {
    // includes a blocking admission timeout/back-pressure result
    // check e.result() before applying application policy
}
```

Exception types:

| Exception | Raised when | `result()` type |
|------|----------|---------------|
| `submit_error_t` | send/publish failure | `submit_result_t` |
| `request_error_t` | request failure | `request_result_t` |
| `recv_error_t` | receive failure | `recv_result_t` |
| `bind_error_t` | bind failure | `bind_result_t` |
| `connect_error_t` | connect failure | `connect_result_t` |
| `config_error_t` | option-set failure | `config_result_t` |
| `close_error_t` | close failure | `close_result_t` |
| `handler_error_t` | handler registration failure | `handler_result_t` |

All inherit from `binding_error_t` and expose `code()`, `internal_errno()` to
check the native code. Some recv APIs return a `recv_result_t` integer code
instead of throwing (see the samples).

---

## C API Mapping

| C API | C++ API |
|-------|---------|
| `zlink_ctx_new()` | `zlink::context_t{}` |
| `zlink_ctx_term()` | destructor, or `ctx.term()` |
| `zlink_socket(ctx, type)` | `zlink::pair_socket_t{ctx}`, etc. |
| `zlink_bind(s, ep)` | `socket.bind(ep)` |
| `zlink_connect(s, ep)` | `socket.connect(ep)` |
| blocking `zlink_send(..., parts, count, ...)` / `zlink_send_rid(..., parts, count, ...)` | `socket.send().message(m).submit()` |
| DONTWAIT send + completion pull | `co_await socket.send().message(m).async()` |
| `zlink_recv(..., parts_out, capacity, count_out, ...)` | `socket.recv(received)` |
| `zlink_msg_data(msg)` | `part.data()` / `part.bytes()` |
| `zlink_msg_size(msg)` | `part.size()` |
| `zlink_routing_id_t` | `zlink::routing_id_t` |
| `zlink_socket_monitor_open(...)` | `socket.monitor_open(...)` |
| `zlink_poller_new()` | `zlink::poller_t{}` |
| `zlink_timer_new()` | `zlink::timer_t{}` |

---

## Native Library / Deployment

```cpp
int major, minor, patch;
zlink::version (major, minor, patch);
std::printf ("zlink %d.%d.%d\n", major, minor, patch);

if (zlink::has ("draft")) {
    // draft API supported
}
```

Threading rules:

| Item | Rule |
|------|------|
| `context_t` | shareable across threads |
| Sockets | **single-thread use only**. No concurrent access |
| Completion and receive delivery | observed by caller-owned terminals or pull loops |
| `message_t::bytes()` | span valid only while the message lives |

A synchronous `submit()` without a flag stops its calling thread while waiting
for HWM admission. This only parks that plain thread. In a coroutine that must
keep making progress, use `co_await async()`. Managed send does not expose a
public DONTWAIT flag terminal.

```cpp
// correct pattern: one socket per thread
std::thread worker ([&ctx] {
    zlink::dealer_socket_t socket (ctx);
    socket.connect ("tcp://...");
    // use socket only from this thread
});
```

---

## Samples

Verified samples live under `bindings/cpp/samples/`.

| File | Description |
|------|------|
| `pair_recv_sample.cpp` | PAIR send/receive |
| `dealer_router_recv_sample.cpp` | DEALER/ROUTER send/receive (request/reply) |
| `pubsub_recv_sample.cpp` | XPUB/SUB publish/subscribe |
| `stream_recv_sample.cpp` | STREAM raw TCP |
| `stream_packet_pull_sample.cpp` | STREAM PACKET pull |
| `monitor_recv_sample.cpp` | Monitor event receive |
| `request_reply_async_sample.cpp` | ROUTER/DEALER async request/reply |

> SPOT/Actor examples are covered by the framework C++ samples, not the core
> binding — see [Bingo](https://github.com/zlinksystems/zlink/tree/main/framework/languages/cpp/samples/Bingo)
> etc. under `framework/languages/cpp/samples/`.

```bash
cd bindings/cpp
# samples build only when ZLINK_CPP_BUILD_SAMPLES=ON
cmake -B build -DZLINK_CPP_BUILD_SAMPLES=ON && cmake --build build
./build/sample_cpp_pair_recv_sample
# or run all at once: ./samples/run_samples.sh
```

---

## See Also

- Socket patterns: [overview](../../../../core/doc/guide/03-0-socket-patterns.en.md) — [PAIR](../../../../core/doc/guide/03-1-pair.en.md) · [PUB/SUB](../../../../core/doc/guide/03-2-pubsub.en.md) · [DEALER](../../../../core/doc/guide/03-3-dealer.en.md) · [ROUTER](../../../../core/doc/guide/03-4-router.en.md) · [STREAM](../../../../core/doc/guide/03-5-stream.en.md) · [Proxy](../../../../core/doc/guide/03-6-proxy.en.md)
- Operations: [Socket options](../../../../core/doc/guide/12-socket-options.en.md) · [TLS](../../../../core/doc/guide/05-tls-security.en.md) · [Monitoring](../../../../core/doc/guide/06-monitoring.en.md) · [Thread safety](../../../../core/doc/guide/11-thread-safety.en.md) · [Message API](../../../../core/doc/guide/09-message-api.en.md) · [Routing ID](../../../../core/doc/guide/08-routing-id.en.md)
