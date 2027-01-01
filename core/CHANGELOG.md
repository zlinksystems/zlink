# libzlink Core Changelog

All notable changes to the Core library (`core/`, tags `core/vX.Y.Z`) are
recorded here, one section per version, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/). Entries before
0.17.0 are in [`CHANGELOG-history.md`](./CHANGELOG-history.md). The public C ABI
(`core/include/**`, `core/src/libzlink.vers`) is stable from 1.0.0 on; before
that it was unchanged across the 0.17 line unless a section says otherwise.

Release notes: the GitHub Release created by the `Build libzlink Core
Libraries` workflow for a `core/vX.Y.Z` tag embeds that version's section.

## [Unreleased]

## [1.35.0]

### Added

- `ZLINK_DISCONNECT_REASON_MESSAGE_TOO_LARGE` (`6`), with the alias `ZLINK_DISCONNECT_MESSAGE_TOO_LARGE`, is a new value of `zlink_disconnect_reason_t`. The monitor's `DISCONNECTED` event reports it when Core ends a ready ZMP connection because a received message exceeded a size limit (#1016).

### Fixed

- When the parts before the last one already exceeded the receive HWM, the sender got success but the receiver never received that message or the later ones on that connection. The receiving side now follows the same rule as the sending side: once every earlier message has been received, it admits the whole record (#1016).
- When a ready ZMP connection ended in the middle of a frame or because of a malformed frame, `DISCONNECTED` reported `ZLINK_DISCONNECT_REASON_HANDSHAKE_FAILED` and the connecting side could stop reconnecting. It now reports `ZLINK_DISCONNECT_REASON_TRANSPORT_ERROR`, and the connecting side reconnects according to `ZLINK_OPT_RECONNECT_IVL` (#1222).
- Messages that a ROUTER had already received could be lost when a connection that it had initiated with `ZLINK_OPT_RECONNECT_IVL` set to 0 or -1 ended. They now stay receivable until another connection is selected for the same routing ID, as the ROUTER specification §10.1 says (#1315).
- On Linux and macOS, a child process that the application starts with `fork` and `exec` no longer inherits the sockets that Core and the UDP client library open or accept. Before, a port could stay in use while the child was running, and binding it again failed with `EADDRINUSE`. On macOS the flag is set right after the socket is created, not atomically. The UDP client library on Windows also creates non-inheritable socket handles (#1001, #1225).

### Changed

- One record now has a size limit even when `ZLINK_OPT_MAXMSGSIZE` is unlimited: the receiver's payload limit plus 1 MiB, counting the fixed cost of each part. Submitting a record to one peer above the limit that the sender knows ends with `ZLINK_SUBMIT_INVALID_ARGUMENT` and `EMSGSIZE`, and the connection stays up. A receiver that reads a frame header above the limit terminates the connection. The `06-auto-hwm` specification documents the limit (#1016).
- When several threads use one socket at the same time, a waiting call rechecks the socket briefly before it yields, which can reduce the wait under brief contention (#1902).

The public API gains one enum value. Existing values and functions are unchanged, and the ABI stays compatible; linker SOVERSION remains 0.

## [1.34.5]

### Fixed

- When a socket closed, the last messages it had sent could fail to reach the peer even though `ZLINK_OPT_LINGER` was set. The accepting side and the connecting side now both follow the socket's current `ZLINK_OPT_LINGER` value when `zlink_close()` handles the remaining output, and a session whose pipe has already ended no longer reconnects (#1408).
- When a very large number of connections arrived, connecting and closing slowed down because the automatic HWM was recalculated. An insufficient budget no longer causes a full recalculation for each connection; Core adds the new connection to the existing plan at the minimum for its role, and the `06-auto-hwm` specification documents this rule (#1407, #1414).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.34.4]

### Fixed

- Corrected how a connection announces its peer weight (#1311).
- Updated `ROUTER`–`ROUTER` count `2` connection close receive ordering so a receiver that observes a clean EOF on the Completion connection first keeps receiving on the Application connection until its own EOF or the one-second network drain limit, and updated the ZMP §4.1 and `zlink_close` specifications accordingly (#1346, #1301).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.34.3]

### Changed

- A SUB socket copies large messages less. In our benchmark, PUB/SUB over TCP received 65,536-byte messages 2.4 times as fast as before (#56).
- A SUB socket now receives a multipart publication in one receive turn, and the ZMP decoder continues reading into the unused tail of a read buffer still held by received messages; holding a small number of received messages for a long time can therefore retain more memory per held message.
- The order in which Core closes a tcp, tls, ws, wss or ipc connection has changed. Core ends its sending side first and keeps the socket until the peer closes it too, throwing away what still arrives. Of the two connections between two ROUTER sockets, the one that carries the replies ends first. Core waits for the peer for the rest of the `ZLINK_OPT_LINGER` period and never longer than one second; with `ZLINK_OPT_LINGER` -1 it waits for up to one second, and with 0 it closes the connection at once, as before. `zlink_ctx_term()` includes this wait, so it can take up to one second longer. If the peer does not receive the last messages within that time, they can be lost. A connection whose handshake is not complete is closed at once, as before. `zlink_close()` and `zlink_disconnect_rid()` do not wait (#740).

### Fixed

- Fixed Windows signaler notification draining (#1186).
- Blocking `zlink_publish()` with `ZLINK_PUB_OPT_NODROP`, and blocking `zlink_send()`, `zlink_send_rid()`, `zlink_request()`, and `zlink_reply()` now wake and release their own credit waits cleanly (#1062).
- Improved DEALER and PAIR blocking send and request handling when endpoints are disconnected (#1032).
- `CONNECTION_READY` now reports changes to the ready connection count in order (#1034).
- Improved DEALER waiting send and request handling when endpoints change (#1033).
- Fixed inproc socket lifecycle handling (#1142).
- One thread owns each end of an inproc connection until it ends, also while sockets and the context close (#1028).
- Library state that other threads can use stays valid until the process ends (#1060).
- Reconnecting after a connection has ended is fixed for DEALER and ROUTER (#56).
- A `zlink_request()` that waits for its peer to make room sleeps. Before, it could use a full CPU core until room came or `ZLINK_OPT_SNDTIMEO` passed, when no poller received the socket's completions. When the time is up it tries once more, like `zlink_reply()` (#56).
- In a context with `ZLINK_IO_THREADS` 0, a waiting `zlink_send_rid()` ends as soon as another thread disconnects its peer with `zlink_disconnect_rid()`. Before, it ended after `ZLINK_OPT_SNDTIMEO` (#56).
- A waiting `zlink_request()` ends with `ZLINK_SUBMIT_NOT_FOUND` as soon as another thread removes its target with `zlink_disconnect_rid()` or `zlink_disconnect()`, like a waiting send. Before, it could wait until `ZLINK_OPT_SNDTIMEO` passed or end with `ZLINK_SUBMIT_NOT_CONNECTED` (#56).
- A STREAM send with `ZLINK_SEND_FLAGS_NONE` to a RID whose connection is gone returns `ZLINK_SUBMIT_NOT_CONNECTED` at once. Before, it waited for the whole `SNDTIMEO` and returned `ZLINK_SUBMIT_BACKPRESSURED`. A STREAM reconnect uses a new RID, so the wait could never succeed (#1023).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.34.2]

### Fixed

- A ROUTER no longer stops the process with `Assertion failed: ok (socket_base_routing.cpp)` (#1069).
- Closing a ROUTER no longer stops the process with `Assertion failed: _pipes.empty () (fq.cpp)`, and a ROUTER no longer uses the memory of a connection that already ended (#1069).
- A STREAM `zlink_send_rid()` that starts after the monitor delivered `DISCONNECTED` for that connection returns `ZLINK_SUBMIT_NOT_CONNECTED`. Before, it could return `ZLINK_SUBMIT_OK` and the message was lost. A connection that Core ends because of an invalid STREAM packet reports `DISCONNECTED` once; it could report it twice (#908).
- A connection that ends right after it was accepted no longer stays in the ready count of `CONNECTION_READY` (#908).
- On Linux and macOS, processes that bind `ipc://*` for the first time in one working directory at the same moment all succeed when `TMPDIR`, `TEMPDIR` and `TMP` are unset. Before, one of them could fail with `EEXIST` (#1024).
- On Windows, an application that maps its configurations to one value (`CMAKE_MAP_IMPORTED_CONFIG_DEBUG=Release`) and copies `$<TARGET_RUNTIME_DLLS>` configures again. The two OpenSSL DLLs that the CMake package lists since 1.34.0 had no location for the mapped configuration, so CMake stopped (#958).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.34.1]

### Fixed

- A message with several parts whose total is larger than the send HWM is sent once every earlier message on that connection has been read. Before, when earlier messages were still queued as the send began, `zlink_send()` or `zlink_reply()` could stay blocked even after the peer had read them all, and later messages on that connection were blocked too (#56).
- A message with several parts whose total is larger than the receive HWM is received once every earlier message has been received. Before, when it arrived while earlier messages were still unread, neither it nor the messages behind it on that connection were ever received. With PUB/SUB this also affected a body of one part, because the topic is a part of its own (#56).

In each direction of a connection, at most one message can exceed the HWM, as before.

### Known issues

- When the parts before the last one already exceed the receive HWM, the sender gets success but the receiver never receives the message or the ones behind it. Send the data as one part, or raise the receive HWM.

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.34.0]

### Added

- A DEALER or ROUTER sends its initial weight in READY, so a new network connection takes part in selection with that weight from the start. When it is not 100, `PEER_WEIGHT_CHANGED` is reported once as the connection is attached. Core 1.33.0 and older ignore the new property, so versions can be mixed (#521).

### Fixed

- On macOS, `libzlink_udp_client.dylib` has the install name `@rpath/libzlink_udp_client.dylib`, like `libzlink`. With `@loader_path`, a program that links it found it only when the program was in the library's own folder (#849).
- A ROUTER or DEALER receive that already holds the first part of a complete record now returns the whole record even when its connection ends during the call (#56).
- The TCP keepalive options (`ZLINK_OPT_TCP_KEEPALIVE`, `_IDLE`, `_CNT`, `_INTVL`) take effect in the macOS arm64 package. Since 1.31.0 that package was built on an Intel machine, where the build could not run its feature probes and left the keepalive code out, so setting the options succeeded but did nothing. The probes now only compile, so the result no longer depends on the build machine (#799).
- `ZLINK_OPT_BINDTODEVICE` works in the macOS arm64 package. For the same reason it was refused with `ENOTSUP` since 1.31.0 (#799).
- On Windows, the CMake package lists the two OpenSSL DLLs that `zlink.dll` loads. An application that copies `$<TARGET_RUNTIME_DLLS>` beside its program now also starts on a machine without its own OpenSSL (#849).
- Closing a socket while it is still connecting no longer frees a connection attempt before the operating system has finished it. The late completion could use freed memory; this affected tcp, ipc, tls and ws (#56).
- A ROUTER that disconnects from another ROUTER and connects to it again right away no longer stays disconnected. In rare cases, the two connections of the new attempt could end up in different attempts, and Core then stopped retrying. Core now ends both connections of an attempt together and keeps retrying as long as the endpoint is connected. This also applies after a protocol error: a ROUTER or DEALER used to give up on the endpoint after the first one, and now retries at the reconnect interval (#772).
- `ZLINK_OPT_RECONNECT_IVL_MAX` also takes effect when the peer accepts the connection but the handshake fails. Before, the interval started over after every accepted connection and never grew (#772).
- `zlink_close()` succeeds while a `zlink_reply()` or `zlink_request()` on another thread waits for its peer to make room. Before, it failed with `ZLINK_CLOSE_BUSY` until the call ended or `ZLINK_OPT_SNDTIMEO` passed. The waiting call now ends with `ZLINK_SUBMIT_TERMINATED`, like a waiting send (#56).
- A blocked `zlink_send()`, `zlink_send_rid()`, `zlink_request()`, or `zlink_reply()` no longer misses a close, a context shutdown, or new room that arrives just before it goes to sleep. It could then sleep until `ZLINK_OPT_SNDTIMEO`, or forever with -1. This affected contexts with `ZLINK_IO_THREADS` 0, and requests on a DEALER whose completions a poller receives (#56).
- `zlink_reply()` no longer returns `ZLINK_SUBMIT_BACKPRESSURED` before `ZLINK_OPT_SNDTIMEO` has passed; on Windows it could return several milliseconds early. When the time is up it tries once more, so a peer that made room at the last moment gets the reply (#803).
- On Windows, child processes no longer inherit the TCP, TLS, WebSocket and UDP sockets that Core opens or accepts. A child started with inherited handles kept a port listening after its socket was closed, and `zlink_ctx_term()` could wait until that child ended (#790).
- The monitor's `remote_addr` keeps the endpoint given to `zlink_connect()` after a reconnect. Before, a host name could turn into the resolved address (#56).
- Monitor and Auto-HWM statistics include the oversized messages that a network connection accepted into an empty queue. Before, only inproc ones were counted (#56).
- With inproc, connecting before binding keeps the HWM set on the connecting socket and treats `ZLINK_OPT_CONFLATE` on the binding socket the same as the other order (#56).
- Ending an inproc connection could use the peer socket after it was freed. It no longer does (#56).
- Unloading the UDP client library also removes its thread cleanup function (#886).
- The Linux package no longer contains a static UDP client library that only tests use (#56).

### Changed

- Multipart records are admitted, accounted, and read once per record instead of once per part (#56).
- A `DONTWAIT` `zlink_request()` on a DEALER skips a peer that is paused, has no room, or has reached its limit of pending requests, and goes to another peer that accepts it. It is blocked only when no peer accepts it (#56).
- Core executes fewer instructions per message when sending and receiving over inproc and when a request is answered (#56).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.33.0]

### Fixed

- `zlink_reply()` sends a reply only over the connection pair that carried its REQUEST. Before, a late reply could go to another connection with the same routing ID, and a different request waiting there could end with that reply as its own result. The fix is on the replying side: upgrade the process whose ROUTER calls `zlink_reply()`; upgrading only the requesting side does not fix it (#56).
- After a reply ends with `ZLINK_SUBMIT_BACKPRESSURED`, `ZLINK_POLLOUT` follows the connection pair that the reply waits for instead of the connection currently selected for the routing ID, and it also rises when that pair ends (#56).

### Changed

- A reply token ends together with the connection pair that carried its REQUEST. A reply after that returns `ZLINK_SUBMIT_NOT_FOUND`; a reply that meets the end while it is being submitted returns `ZLINK_SUBMIT_NOT_CONNECTED` and consumes the token. Neither waits for the peer to reconnect, and submitting again does not succeed (#56).

Public API and ABI are unchanged (`core/include/zlink/socket/api.h` changes a comment only); linker SOVERSION remains 0.

## [1.32.0]

### Added

- STREAM unreliable submits work on INPROC routes too; an INPROC body is queued like on other non-UDP connections, within the 890 B unreliable body limit (#30).

### Changed

- The Core I/O thread runs one due timer between Asio handlers, so timers and mailbox commands keep progressing under a busy socket (#29).
- A credit edge or a correlation reservation return wakes a target's WRITABLE waiters in FIFO order only while they fit, sized in accounted bytes; credit and correlation waiters wait in separate FIFOs, and a waiter that took woken records without resubmitting is rechecked when it finds its completion queue empty (#56).
- A refused `DONTWAIT` SEND or REQUEST takes the socket's public-API sync once instead of twice (#56).
- Auto-HWM extends a plan whose automatic directions have mixed roles (ROUTER and STREAM on one context) at attach instead of recalculating it in full (#26).

### Fixed

- A timed REPLY whose progress wait expired registers `POLLOUT` recovery for the source routing ID before returning `EAGAIN` (#25).
- WebSocket read completions are bounded so a kqueue drain shutdown finishes (#29).
- The WebSocket read immediate executor builds with MSVC (#29).
- A multi-part ROUTER `zlink_reply()` whose last part hits the application pipe byte HWM now waits for credit within `SNDTIMEO` and resubmits the whole record, instead of ending with `EIO` after the first part's admission was kept (#56; #450).

Public API and ABI are unchanged (`core/include/zlink/socket/api.h` changes a comment only); linker SOVERSION remains 0.

## [1.31.0]

### Added

- STREAM unreliable delivery now uses the shared per-connection unreliable queue on TCP, TLS, WebSocket, secure WebSocket, and IPC routes, alongside UDP (#38, #6860, #6861).

### Changed

- Sending no longer calls `getpid()` on every send. A process-wide fork generation counter, advanced by a `pthread_atfork` child handler, tells a forked child that inherited sockets apart from the parent instead. A child created without the `pthread_atfork` handlers (a raw `clone` or `fork` system call) is not detected (#25; #205).
- Reuse closed large message bodies by size class on the owning thread (#25).
- Keep blocking receive wakeups live across command drains, acknowledge only readable Core Poller primaries, and skip finished registrations during acknowledgement (#14; #6848).

### Fixed

- A STREAM socket reports one `CONNECTION_READY` edge per INPROC peer, with the peer's packet routing ID and `value=1`. It used to report an extra edge with the pipe routing ID first (`value` counted 2 for one peer), and after the peer closed it published a count snapshot of 1 instead of 0. TCP and IPC were already correct (#30; #220).
- Wake byte-credit waiters when a refused record fits again, even below the low-water mark (#110).
- Stop reading a STREAM byte stream while the session pipe refuses writes, so receive backpressure is preserved (#85).
- Make decoder admission a single decision, including the empty-pipe exception (#171).
- Restore `POLLOUT` after a backpressured raw REPLY's routing ID recovers (#102).
- Keep accepted ROUTER sessions progressing through READY and return the accepted READY lease after routing-ID delivery, so probe and close/termination paths make progress (#57, #5306).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.30.0]

### Added

- Preview: STREAM sockets can listen on `udp://` endpoints. `zlink_stream_send_unreliable` sends an unreliable message on a channel, and `zlink_stream_get_udp_message_info` reads the UDP details of a received packet header. New STREAM options: `ZLINK_STREAM_OPT_UDP_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PROTOCOL_ID`, `ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY` and `ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS` (#6533; #6765, #6772). The UDP API is a preview and may change in a minor release.
- The Core release archives and the Zlink NuGet package carry the `zlink_udp_client` library (#6533; #6764).

### Changed

- Request submit failure cleanup sets the returned result and `errno` from one value; behavior is unchanged (#6730).

Public API additions only; existing API and ABI are unchanged and linker SOVERSION remains 0.

## [1.29.0]

### Fixed

- When `zlink_close` races `zlink_request` or a ROUTER `zlink_reply` on the same socket, the outcome is now one of the two the socket spec defines: if the call is admitted first, `zlink_close` returns `ZLINK_CLOSE_BUSY` (`EBUSY`); if close is accepted first, the call returns `ZLINK_SUBMIT_TERMINATED` with `ESHUTDOWN`. Before, a racing reply could return `ZLINK_SUBMIT_NOT_FOUND`/`ENOENT` and a racing request could return `ZLINK_SUBMIT_OK` with completion id 0. ROUTER request-reply control calls take the same admission first (#6716; `35adc70082`).
- `zlink_proxy` now returns an error result with `errno` set to `ESHUTDOWN` when its frontend or backend socket is closed. Before, it kept running, and with both sockets closed it spun in a busy loop (#6720; `43c42a003e`).
- After `zlink_close` is accepted, `zlink_recv` and the other receive calls return `ZLINK_RECV_INVALID_STATE` with `ESHUTDOWN`, and a receive blocked on the socket wakes up with that result. Before, a buffered record could still be returned with `OK`, a call could return `NO_DATA`/`EAGAIN` while records were buffered, and a blocked receive could stay parked. `zlink_monitor_status` for a closed source socket returns `ZLINK_CONFIG_NOT_SUPPORTED` (`ENOTSUP`) instead of `OK` or `ESHUTDOWN` (#6729; `c167c42e67`).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.28.0]

### Fixed

- Do not reserve a completion slot or register a WRITABLE wait token for a backpressured `DONTWAIT` SEND when both `user_context_` and `completion_id_out_` are NULL; the call still returns `ZLINK_SUBMIT_BACKPRESSURED` with `EAGAIN` (#6637; `152b3b84f1`, `e184ad5a8a`).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.27.0]

### Changed

- Wake the request completion owner only when the completion queue transitions from empty to non-empty, reducing redundant wakeups (#3560; `68a23494f4`).

### Fixed

- Report the required option size from `getsockopt` when the supplied buffer is too small (`22db582f2e`).
- Allow readiness queries on a registered poller to proceed while a socket is closing, instead of rejecting close with `BUSY` (#5402, #5514; `56db8d4a85`).
- Wake an empty request pipe reader after synchronizing public API submission, preventing a missed wakeup (#4724, #5027; `c27111972c`).
- Drain an already accepted final frame before closing the connection engine (#4889, #4984; `d3cab8d18f`).
- Preserve the signaler pair failure when its temporary directory cannot be created (#4891, #4981; `7648a71e29`).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.26.0]

### Fixed

- `zlink_disconnect(endpoint)` ends only connect registrations and auto-reconnect intents; `zlink_unbind(endpoint)` ends only the bind registration and the connections accepted through it. Before, both closed every registration of the endpoint, so a disconnect could close a listener bound on the same address. `zlink_disconnect` on a bind-only endpoint returns `ZLINK_CONNECT_NOT_FOUND` (#4846, #4864).
- A connecter uses the I/O thread of its own session (#3541, #4303).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.25.0]

### Fixed

- Recheck the mailbox before detaching an idle asynchronous command owner, so a command arriving at that boundary is not left pending. This also addresses the first inproc send returning `EAGAIN` (#4186, #4234).
- Handle `SHUTDOWN` during close and preserve submit/close ordering across the bindings (#4060; Java #4193, .NET #4196, Node.js #4195).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.24.0]

### Fixed

- Release a message's last content reference in one place, so pooled zero-copy slice metadata of a nested view returns to its pool instead of leaking (#3918, #3930).
- Fix the underlying type of the send and receive flags enums to `unsigned int` under C++, so an unknown bit reaches the existing `EINVAL` check instead of undefined behavior. The C declaration, names, and signatures are unchanged (#3918, #3930).
- Admit a complete multipart record on an empty queue even when its `MORE` prefix exceeds a small HWM; before, such a record stayed backpressured even after the receiver resumed (#4118, #4135).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.23.0]

### Fixed

- Restart the poller before its final drain so handlers posted after `stop()` run, including deferred engine deletion (#3453, #3513).
- Transfer pending asynchronous commands to the inline owner when monitor command processing is released, without waiting for an idle turn (#3495).

Public API and ABI are unchanged; linker SOVERSION remains 0.

## [1.22.0]

### Fixed

- Exclude internal socket progress from public API admission so closing a socket
  immediately after detaching its monitor no longer returns `EBUSY` and leaves
  context termination waiting (#3444, #3448).

### Changed

- Schedule socket monitor delivery explicitly when an event is enqueued instead
  of polling every 10 ms while idle (#2277, #3245).

Public API and ABI are unchanged; linker SOVERSION remains 0. The binding tree
has no code changes since Core 1.21.0; its only change updates the C++ Conan
recipe checksum for the 1.21.0 release asset (#3220).

## [1.21.0]

### Added

- Added coherent, per-connect connection-attempt snapshots and POLLCONNECT
  readiness. Snapshots expose opaque intent/revision/failure tokens and typed
  failure causes; successful recovery retains the last failure (#1710, #2692).

### Fixed

- Consume replies already queued before pair termination, including connection
  handover, before completing outstanding requests with termination (#2981, #3021).
- Resolve numeric bind addresses without a network-interface lookup (#3035, #3064).
- Release an inproc endpoint without waiting for a peer's termination ACK
  (#3035, #3072).
- Finish outstanding Asio accept completions before listener shutdown (#2658, #2967).
- Report monitor READY from the logical-ready count (#2396, #2876).
- Complete pending inproc connects during context termination and use the active
  control runtime for scheduled reconnect work (#2899, #2901).
- Remove the unsupported Windows AF_UNIX datagram signaler attempt while
  retaining the stream pair and conditional TCP fallback (#3053, #3158).
- Join private inproc reconnect work before socket close, so `zlink_close` no
  longer fails with `EBUSY` when no user call is running on the socket
  (#3197, #3199).

## [1.20.0]

### Fixed

- Fixed completion poller registration during handshake stopping the temporary
  transport owner's executor, which could prevent a pair from reaching READY
  within 30 seconds (#2504, PR #2505). The Core fix affects C++, .NET, Java,
  and Node.js bindings.

## [1.19.0]

### Fixed

- Fixed `zlink_socket_set_receive_flow_state` writing controls to pipe send ends
  after releasing the socket turn. A send on another thread could overlap with
  the control writer, causing assertions at `pipe.cpp:795/798` or a SIGSEGV.
  The socket turn now remains held through the last control write and deferred
  control flush (#1622, PR #1623).

### Changed

- Updated the Conan/vcpkg recipes for Core 1.18.0 release assets and checksums.

## [1.18.0]

### Changed

- Removed the cumulative O(n²) cost of rechecking all existing writable waiters
  when registering a waiter for a backpressured REQUEST. Registration checks only
  the new waiter; all correlation waiters are rechecked only when a correlation
  is actually released.
  In the public API measurement for #1590, registering 1,000 waiters took
  0.918ms, down from 300.106ms (#1466, #1590).

## [1.17.0]

### Fixed

- The `ws` and `wss` transports send each STREAM message as a separate WebSocket
  message. Previously, Core could combine multiple length-prefixed STREAM frames
  in one WebSocket message, and the receiver closed the connection with
  `frame length does not match prefix` (#1545, #1553).
- Renamed the local buffers from `small` to `short_buffer` in
  `unittest_recv_admission.cpp` to avoid the Windows SDK macro collision that
  prevented the test from compiling on Windows (#1553).

## [1.16.0]

### Changed

- Auto HWM no longer accepts runtime memory hint option 20. The snapshot keeps
  its ABI field and reports zero. Core resolves the memory limit from the
  explicit input or detected process and cgroup limits, including parent
  cgroups. Connection admission uses that resolved limit even when a manual
  Core budget is set; the budget still governs HWM planning (#1476).

### Fixed

- Monitor ready counts now remove only the matching connection. Closing a
  monitor while a poller waits reports socket close rather than context
  termination (#1476, #1083).
- `zlink_socket()` returns `NULL` with the preserved errno (for example
  `EMFILE`) when the socket mailbox cannot create its signaler because the
  process file-descriptor limit is reached. It used to return a socket whose
  mailbox fd was `-1`, and the first `zlink_connect()` aborted with
  `Bad file descriptor` in `signaler.cpp`. The rejected socket's cleanup no
  longer starts the context control runtime (#1481).
- `ZLINK_OPT_BINDTODEVICE` is applied to the OS socket of `tcp`, `tls`, `ws`
  and `wss` transports: before bind on a listener and before connect on a
  connecter. It was stored but never applied since before 1.10.0. On a platform
  without interface binding, setting a non-empty value fails with
  `ZLINK_CONFIG_NOT_SUPPORTED` (#1469).

## [1.15.0]

### Changed

- A `DONTWAIT` SEND or REQUEST wait token no longer has a deadline. It ends
  only on resource recovery (`ZLINK_SEND_ADMITTED`), explicit target removal
  (`ZLINK_SEND_NOT_FOUND`, STREAM `ZLINK_SEND_NOT_CONNECTED`), or socket close
  and context termination. `SNDTIMEO` applies only to a blocking `NONE`
  submission. Core no longer produces `ZLINK_SEND_TIMED_OUT` (803); the value is
  kept for ABI preservation. This reverts the 1.11.0 wait-token deadline (#1452).

### Fixed

- CMake compiler-flag probes now use valid result variable names, so `-Wall`,
  `-Wextra`, `-pedantic` (and MSVC `/W4`, `/WX`) and `LIBZLINK_WERROR` are
  applied; the warnings they report are fixed in source (#1420).
- Platform feature-test macros are defined before feature probes, so Linux
  builds detect `SO_BINDTODEVICE` (#1420). Correction: this release does not
  apply `ZLINK_OPT_BINDTODEVICE` to sockets; the option is stored only. The fix
  is #1469.

### Removed

- The internal socket priority path (`SO_PRIORITY`), which no public option
  could enable, and the unused `O_CLOEXEC` and TIPC build probes (#1420).

## [1.14.0]

### Fixed

- Classifies `ETERM` from a terminating pipe as a connection error when processing received DATA (#1434).
- Sends terminal ERROR frames after the active asynchronous write completes. Failed or cancelled writes close the connection without another write, preventing WS/WSS write-buffer use-after-free (#1434).
- Closes connections on handshake timeout while a terminal ERROR frame is pending (#1434).
- Detaches the engine before notifying the session of an error and returns after session termination, preventing access to destroyed sessions (#1434).

## [1.13.0]

### Fixed

- Public data receives use the handle receive bit for admission; one call owns one record (#1292).
- Removed recursive trie traversal for long subscription topics to prevent Windows stack exhaustion (#1334).
- Direct engine termination emits a `DISCONNECTED` monitor event for the physical disconnect (#1334).
- Fixed READY processing reporting protocol errors for terminating ROUTER lanes (#1334).
- Corrected TSan instrumentation and classification of normal ROUTER pair termination (#1293).

## [1.12.0]

### Changed

- STREAM sockets are bind-only. `zlink_connect` is rejected with
  `ZLINK_CONNECT_NOT_SUPPORTED` (602) and `ENOTSUP`. An accepted peer is
  disconnected with `zlink_disconnect_rid`; a RID that does not exist returns
  `ZLINK_CONNECT_NOT_FOUND` (605) (#1164).

### Fixed

- NODROP PUB/XPUB no longer ends a record partway through when HWM is reached
  after writing the topic frame. HWM is checked once at record start for each
  pipe whose filter matches, and an accepted record is written to completion
  (#1157).
- `zlink_close` no longer waits forever when a monitor detach races with the
  async mailbox owner stopping. The stop request and its acknowledgement are
  decided under one lock, so a completed handoff cannot become pending again
  (#1209).
- A transport pair is published as READY only after its connection ID is set.
  The READY monitor event carries the ID fixed at that decision instead of
  reading it again, so it no longer reports connection ID 0 (#1209).
- CONNECTED and ACCEPTED monitor events are recorded before the engine is
  attached, so they no longer arrive after the HANDSHAKE and READY events of the
  same connection (tcp, ipc, tls, ws) (#1209).
- The XSUB receive path no longer takes a subscription mutex. Subscription
  changes and snapshots are serialized by the socket's existing turn (#1202).

## [1.11.0]

### Changed

- WRITABLE completion reports ADMITTED as send_result 0, NOT_FOUND as
  801 (ENOENT), NOT_CONNECTED as 802 (ENOTCONN, STREAM), and
  TIMED_OUT as 803 (EAGAIN) (#1154).
- A DONTWAIT SEND or REQUEST waiting token ends with TIMED_OUT/EAGAIN if
  submission has not completed by the SNDTIMEO deadline captured at submit;
  SNDTIMEO=-1 has no deadline (#1154).
- When all 65,536 completion reservations for a socket are in use, SEND
  DONTWAIT returns BACKPRESSURED/EAGAIN and ID 0, matching REQUEST;
  previously it returned OUT_OF_MEMORY/ENOMEM (#1165).

### Fixed

- When one thread polls a socket and another sends or receives, command handling
  on the send/receive path no longer consumes the poller notification and leaves
  the poller asleep until another event. Only the poller consumes its
  notification (#1082).
- An immediately admitted send no longer reads SNDTIMEO or the clock (#1154).

## [1.9.0] - 2026-09-26

The public C API and ABI are unchanged from 1.8.0
(`LIBZLINK_ABI_SOVERSION=0`).

### Changed

- `zlink_poller_wait` and `zlink_poll` no longer wait, for any timeout value,
  when nothing registered can become ready: no registration has non-zero
  `events`, or every such registration is a closed socket. The call returns a
  `POLLERR` not yet reported for a closed socket, or `0` with
  `ZLINK_CONFIG_OK`. This covers a poller with no registered source, which
  failed with `EFAULT` (`ZLINK_CONFIG_INVALID_HANDLE`) for a negative timeout
  and slept for a finite one, and a poller whose closed sockets had already
  reported `POLLERR` (#1087).
- A signal that interrupts `zlink_poll` or `zlink_poller_wait` no longer ends
  the call with `EINTR`. The wait continues until an event arrives or the
  original timeout expires (#1087).
- A signal that interrupts `zlink_ctx_term` no longer ends the call with
  `EINTR`. The call keeps waiting until every socket is closed, then
  succeeds (#1087).

### Fixed

- ROUTER no longer discards the pending DATA and REQUEST records of a selected
  route that ends without a successor; they stay receivable. They are
  discarded when another pipe is selected for the same routing id, together
  with a record of that routing id staged by a receive with too few part
  slots. This restores the 1.7.0 behavior that 1.8.0 broke (#1087).

## [1.8.0] - 2026-09-26

The public C API adds ROUTER route publication. Existing symbols and the ABI
are unchanged (`LIBZLINK_ABI_SOVERSION=0`).

### Added

- ROUTER publishes the route it selected for each routing id:
  `zlink_router_route_t`, `zlink_router_routes_snapshot`,
  `zlink_router_recv_route_generation` and the poll event
  `ZLINK_POLLROUTE = 64` (#1087).

### Changed

- ROUTER discards records from routes it did not select, at the selection
  change and in the common receive path. A discarded REQUEST does not receive
  a reply token (#1087).
- A blocking DEALER REQUEST submit that knows only weight-0 routes returns
  `NOT_ADMITTED` without waiting (#1087).
- The PUB/SUB conflate queue is a lock-free SPSC queue, and the writer ledger
  subtraction for replaced frames is made in one place. A replacing record now
  keeps the replaced record's position in receive order; it no longer moves to
  the tail, so the receive order across topics can differ from 1.7 (#1087).
- After `zlink_ctx_shutdown`, a poller wait on a socket source of that context
  ends without events with `ZLINK_CONFIG_INTERNAL_ERROR` (`ETERM`), and
  `zlink_completion_recv` ends with `ZLINK_RECV_TERMINATED`. Completions that
  were not yet received are discarded, as on socket close; 1.7 could still
  return already published completions depending on command-processing order
  (#1087).
- Registering `ZLINK_POLLROUTE` on a source that is not a ROUTER socket fails
  with `ENOTSUP` (#1087).
- Public endpoint disconnect waits for bind endpoint release outside the
  socket turn, and monitor lossy state is published with release/acquire
  (#1087).

### Fixed

- The fair queue no longer returns `ECONNABORTED` in place of the next pipe's
  record after a reject-consume leaves a multipart cursor behind (#1087).
- `term_endpoint` for a failed connect no longer terminates a bind endpoint
  with the same URI (#1087).

## [1.7.0] - 2026-09-24

The public C API and ABI are unchanged from 1.6.0
(`LIBZLINK_ABI_SOVERSION=0`).

### Fixed

- `libzlink` no longer references libstdc++ TLS with the `initial-exec`
  model. Core mutex and condition variable completion replace
  `std::promise` completion, so the first Godot editor import of a C++
  GDExtension on Linux can load the library (#1041).

### Build and tests

- CTest checks that `libzlink` has no `initial-exec` libstdc++ TLS
  references (#1041).

## [1.6.0] - 2026-09-24

The public C API and ABI are unchanged from 1.5.0
(`LIBZLINK_ABI_SOVERSION=0`).

### Fixed

- ROUTER no longer rejects reply-token publication with `ECONNABORTED`
  (`INTERNAL_ERROR 206`) when the source pipe disconnects after a complete
  REQUEST has been received. Physical disconnection does not invalidate the
  reply token (#1051).

## [1.5.0] - 2026-09-24

The public C API and ABI are unchanged from 1.4.0
(`LIBZLINK_ABI_SOVERSION=0`).

### Fixed

- `libzlink` can be loaded with `dlopen()` by hosts with limited static TLS
  surplus. The Beast WebSocket secure PRNG uses a per-thread heap object
  instead of a 112-byte `thread_local` object (#1041).

### Build and tests

- The hotpath benchmark links the shared library, and `ZLINK_BUILD_TESTS` is
  defined only for test targets (#1041).

## [1.4.0] - 2026-09-23

The public C API and ABI are unchanged from 1.3.0
(`LIBZLINK_ABI_SOVERSION=0`).

### Fixed

- The macOS release dylibs remove CMake's absolute `LC_RPATH` entries and add
  `@loader_path` instead. The build and package verification now reject any
  non-relative `LC_RPATH`, preventing a build-machine path from reaching a
  published archive (#962).

## [1.3.0] - 2026-09-22

The public C API and ABI are unchanged from 1.2.0
(`LIBZLINK_ABI_SOVERSION=0`). This release makes the distributed static and
macOS archives safe to consume in their intended configurations.

### Changed

- `libzlink.a` is restricted to the public `zlink_*` C ABI. Its vendored Boost
  implementation symbols are localized before publishing, so a consumer can
  link its own Boost version without collapsing Core and consumer definitions
  onto one symbol. The archive rewrite works on the GCC/binutils versions that
  build the release archives and on macOS; it fails the build rather than
  shipping an archive if that public-surface restriction cannot be established
  (#424, #433).
- The macOS arm64 release archive is a relocatable runtime closure. It bundles
  the required OpenSSL dylibs, rewrites Core and OpenSSL install names and
  dependencies to `@loader_path`, then ad-hoc signs every modified Mach-O
  binary. The package verification checks that closure, its signatures, and a
  clean C consumer before an archive is published (#855).

## [1.1.0] - 2026-09-14

Packaging fix for the Linux release archives. The library itself is
unchanged from 1.0.0: same public C API, same `libzlink.vers`, same
`libzlink.so.0` SONAME.

### Fixed

- The Linux release archives ship `libzlink.so` together with a
  `libzlink.so.0` symlink, the name the dynamic linker resolves. The
  1.0.0 archives instead carried a `libzlink.so.1` copy and no
  `libzlink.so.0`, so consumers that link against the archive directly
  (the C++ binding, the vcpkg port and the Conan recipe) failed at load
  time. Use 1.1.0 rather than 1.0.0 for those consumers; packages
  installed from npm, NuGet and Maven Central were unaffected.

### Changed

- The SONAME major is owned by `LIBZLINK_ABI_SOVERSION` in the root
  `VERSION` file. `core/CMakeLists.txt`, the Linux build script and the
  binding release workflow read it from there instead of deriving it
  from the package version. See `doc/building/versioning.ko.md`.

## [1.0.0] - 2026-09-14

First stable release. The public C API (`core/include/**`,
`core/src/libzlink.vers`) is **unchanged from 0.18.0**: no symbol was added,
removed or altered, so 0.18.0 sources compile and link against 1.0.0 without
edits. The SONAME moves from `libzlink.so.0` to `libzlink.so.1`, so consumers
relink against the new library. From this release on, the C ABI is stable and a
breaking change requires a new major version.

### Fixed

- Provisional byte accounting moves only the bytes a record owns, which fixes
  the high-water-mark underflow that let a socket report negative pending
  bytes (#309).
- Windows reconnect and poller lifecycle are stable: the poller no longer
  observes a half-closed socket after a reconnect (#210).
- A failing Windows `ctest` now fails the build instead of being reported as a
  successful run (#204).

### Changed

- The Conan recipe and the vcpkg port track the released Core version.
- Stream multiclient gating counts frame bytes rather than message counts in
  tests, which makes the gate independent of how a record is split.
- Five broken documentation anchors are corrected (#234).

## [0.18.0] - 2026-09-10

The public C ABI changes in this release (symbols removed and added; SONAME
compatibility with 0.17 is not preserved). Bindings restart at 0.18.0.

### Changed

- Send and receive are whole-message calls: the caller passes a `zlink_msg_t[]`
  array plus a count (send) or a capacity (receive) and one call moves one
  complete record. New public functions: `zlink_send`, `zlink_send_rid`,
  `zlink_request`, `zlink_reply`, `zlink_publish`, `zlink_recv`,
  `zlink_router_recv`, `zlink_subscribe`, `zlink_xpub_recv` (renamed from
  `zlink_xpub_recv_part`). `zlink_stream_recv_packet` and
  `zlink_multipart_close` are unchanged; STREAM RAW receive is `zlink_recv` with
  one part and STREAM send uses count 1. The per-part state a record spread over
  several calls used to leave behind (the "first part to FINAL on one thread"
  rule, `BUSY`, partial retry) no longer exists (Issue #63, PR #86;
  decisions D63-1..D63-8).
- Whole-message receive with a caller capacity smaller than the record's part
  count returns `ZLINK_RECV_BUFFER_TOO_SMALL` (`errno == ENOBUFS`) without
  consuming the record and writes the required part count; retrying with enough
  capacity receives the same record exactly once (D63-3). On success the first
  `count` slots of the caller array are caller-owned messages closed once with
  `zlink_multipart_close` (D63-4).
- Internal: `recv_router_message_direct` / `recv_dealer_message_direct` are
  `recv_router_record` / `recv_dealer_record` (D63-2).

### Removed

- `zlink_send_part`, `zlink_send_part_rid`, `zlink_request_part`,
  `zlink_reply_part`, `zlink_publish_part`, `zlink_recv_part`,
  `zlink_router_recv_part`, `zlink_subscribe_part`, `zlink_xpub_recv_part` and
  the public `zlink_part_flag_t` / `ZLINK_PART_MORE` / `ZLINK_PART_FINAL`.

### Fixed

- CPack NSIS icon path: the two `CPACK_NSIS_MUI_*ICON` lines now point at
  `core/packaging/installer.ico` (the previous `core/installer.ico` never
  existed).

### Verification

- Core ctest 214/214 on the release-gate build (LTO ON); public-surface check
  (`check_public_surface.py`) PASS, 99 functions, exports match. Binding contract
  tests for cpp, rust, java, node, dotnet, go PASS against this Core. The
  `hotpath_gate` result for this tag is recorded in Issue #102.
- Bindings perf (multi routed, tcp) versus the 0.17.4 baseline improved in all
  four measured languages (cpp +8..+187 %, java +16..+240 %, dotnet
  +27..+187 %, node +18..+284 %).

## [0.17.5] - 2026-09-09

### Fixed

- STREAM: accepting a connection reserved the pair's minimum Auto-HWM budget
  against the seed plan (queue count 0, i.e. only the profile's fixed cap), so
  once the fixed cap was consumed every further connection was refused with
  `ENOBUFS` (Balanced profile: about 3,500 connections). The reservation now
  tracks the reserved directions and admits against the effective budget of the
  topology being reserved, the same function the planner uses (spec
  06-auto-hwm §2 effective cap, atomic pair reservation). A STREAM echo server
  now reaches 10,000 TCP connections within the perf contract (connect
  concurrency 1024, ready timeout 10 s): 396.6 kops at 64 B, all six message
  sizes pass; 1,000-connection throughput unchanged (+0.55 %); ctest 213/213
  including the valgrind hotpath gate (machine A, D-BP52, `c72bc2dc63`).
- C perf runner: monitor event timing and errors, the client START-wait errno
  and a dirty-prefix provenance flag are recorded in the report so a failed
  connection barrier carries its cause.

## [0.17.4] - 2026-09-09

### Fixed

- Attaching a pipe no longer runs a synchronous, context-wide Auto-HWM
  replan (O(N) per attach, O(N²) per connection ramp): the attaching
  directions extend the last applied plan in O(log n) and the lowered targets
  of already-attached directions are recorded by the same debounced
  recalculation that option changes use. The convergence obligation is the
  debounce deadline itself (armed once per burst, cleared by the full pass),
  so a deferred shrink never re-triggers replanning. A STREAM echo server with
  4,000 connections on one I/O thread went from failing to accept in time to
  ~205 kops (spec 06-auto-hwm §2 row updated, D-H1; CCU-1…5).
- Context termination is published to every socket before monitor teardown,
  and blocking receive loops observe it on every turn (blocking send already
  did), so `zlink_ctx_shutdown()` interrupts a receive that is draining a large
  backlog instead of waiting for the drain (macOS exposed a ~13 ms window;
  MAC-4).
- REQUEST/REPLY: a reply of exactly 1,025 parts (one over the part-count
  boundary) no longer asserts (RR-1, machine A report D-BP43).
- macOS: `ipc://` bind works again (the `mkdtemp` probe was broken); wake,
  writev-lifetime and stream-packet-progress tests were made deterministic on
  the 3-core runner; the macOS build script gates on ctest (serial tests one at
  a time, then the parallel set) instead of tolerating failures (MAC-1…3).
- Bench (with_stream): the zlink STREAM echo scenario treated a normal TCP
  suffix after a complete frame as malformed; frames are now assembled per RID
  like the other stacks.

### Performance

- Unified socket lifecycle turn: command drain, receive lease and the async
  executor share one turn (receive-owner word, fallback mutex and
  `command_owner_sync` removed); socket-side `_out_sync` removed; route shard
  snapshot for ROUTER sends. STREAM TCP lock acquisitions per message
  15.1 → 8.4 (ALL-1/2).
- Large-payload receive path: the decoder/encoder read target grows on the
  first full read (2×, clamped to the existing maximum) instead of after two
  consecutive full reads, so a 64 KiB frame arrives in one read instead of two
  and the RAW echo fast path is kept. with_stream 64 KiB, 1,000 connections:
  32.3 → 40.3 kops (+25 %), p99 −24 %; peak server RSS +141 MiB at that cell
  (B2, D-B291).
- WS/WSS: a large ZMP body that crosses the encoder batch target is written in
  the same bounded-batch operation as the batch that holds its header instead
  of a separate WebSocket message; ws round-trip Q64/Q1 gate 0.55 → ≥ 1.3
  (DR ws 64 KiB 5.5 → ~30 kops) (SD-4).
- WS: 8-byte masking, batch/scratch sizing 16/64 KiB with growth to 128 KiB;
  large received payloads are built from the decoder's own recycle block
  instead of a copy; server RSS at 64 KiB ws −70 % (ALL-2b/3).
- Hot-path reference `dealer_router_reqrep_inproc` 16455 → 15610 Ir/msg.

### Removed

- Three STREAM gather environment variables that had no effect since the RAW
  engine stopped using gather writes (`ZLINK_ASIO_STREAM_DISABLE_GATHER`,
  `ZLINK_ASIO_STREAM_GATHER_THRESHOLD`, `ZLINK_ASIO_STREAM_TINY_GATHER_THRESHOLD`;
  spec 08-stream runtime defaults updated, D-f).

### Changed

- Linux release artifacts are built on Ubuntu 22.04 (glibc 2.35) instead of
  24.04, so the shipped `libzlink.so` no longer requires glibc 2.38
  (`__isoc23_strtol` and friends) and loads on Ubuntu 22.04 / Debian 12. The
  release provenance now records the highest glibc symbol version each Linux
  library needs.
- Windows random-byte entropy and context-termination `EAGAIN` fixes shipped
  in 0.17.3 are unchanged; Windows release gating is done by GitHub Actions
  (host Smart App Control blocks freshly built test binaries).
- Release workflow: Node 24 action majors; macOS Intel dropped (macOS ARM64,
  Linux x64/ARM64, Windows x64/ARM64 remain).

## [0.17.3] - 2026-09-08

### Fixed

- Windows: the random-byte generator had no entropy source (the `getrandom`
  and `/dev/urandom` paths were compiled out on Windows) and fell back to the
  15-bit, thread-local `rand()`, so unseeded I/O threads produced identical
  sequences and two transport pairs could receive the same 64-bit pair id; a
  stale lane fence then hit the fresh pair and READY never fired
  (`test_zmp_metadata` on the Windows CI runner). Windows now uses
  `RtlGenRandom` (`SystemFunction036`, resolved dynamically) and the `rand()`
  fallback is isolated.
- Context termination no longer aborts on a spurious mailbox wake
  (`wait_for_reaper_done` treated `EAGAIN` from a blocking receive as fatal).

- STREAM sockets no longer stall with received frames left in the inbound
  pipes when one thread pulls packets while another thread sends on the same
  socket. The receive thread's lock-free public receive lease and the command
  owner's `activate_read` application could both modify the receive
  fair-queue; the receive ownership word is now the single gate for receive
  state access (command turn value, mutex-mode entrants re-validate after
  taking the mutex, async executor transitions happen under the mutex). The
  same race was latent for every fair-queue socket type and was what the
  `receive_once_guarded` / `check_read` TSan suppressions had been hiding.
  Regression test: `test_stream_concurrent_pull_send` (D-B218…D-B229).

## [0.17.2] - 2026-09-08

### Added

- Concurrent multipart submission on one socket: each calling thread
  assembles its own multipart record (per-caller slot created by the first
  successful `MORE`, removed on `FINAL`, discard or close). `FINAL` admits the
  whole record atomically through the complete-record path; other threads'
  incomplete records never collide. Applies to PAIR/DEALER/ROUTER SEND,
  REQUEST and REPLY. Contract wording clarified in the socket README (§2,
  part send, HWM, REPLY token), 07-router, 01-zmp control boundary and
  02-message (D-B197…D-B216).
- Regression tests for four-caller concurrent multipart on PAIR/DEALER/ROUTER,
  concurrent REQUEST/REPLY callers, thread-lifetime slot identity, and
  writable-resubmit from another thread while a sequence is open.

### Fixed

- Blocking `zlink_completion_recv(NONE)` on a socket with a completion poller
  registered now drives the transport completion drain itself (it observes
  the mailbox command epoch, drains, and waits on the same epoch with one
  `RCVTIMEO` budget across poller registration changes); previously the reply
  could stay in the transport until an unrelated socket progress.
- Discarded completion payloads (late reply with no pending request, payload
  export failure) are released outside the registry mutex and the physical
  send sync, so a zero-copy free callback may call socket APIs.
- The last user payload reference on REPLY failure or blocking REQUEST
  success is closed outside the physical send scope.
- Same-token duplicate REPLY checkout returns `INVALID_STATE`/`EBUSY` again;
  a token presented with a different RID is `NOT_FOUND`/`ENOENT`; logical RID
  removal returns registry capacity exactly once.

### Performance

- Session-side `pipe_t::write`/`flush` no longer take `_out_sync`; the
  peer-consumed counters are published as a seqlock-guarded C3 ledger and the
  monitor snapshot reads both pairs coherently (G-11b, `5304885197`).
- Every command drain takes the socket turn (the PAIR fast-activation
  exception is gone); the asynchronous executor's mailbox wakes through the
  asio post alone while no public FD user is registered; the immediately
  admitted send no longer reads the clock; `msg_t` hot accessors are inlined;
  two hot-path locks that guarded nothing were removed (G-1, G-3, G-7, G-10,
  G-11a, G-2).
- Hot-path reference cells (Release+LTO, callgrind Ir/msg):
  `dealer_router_reqrep_inproc` 18663 → 16455, `stream_tcp` 14623 → 13970.

### Changed

- C++ binding contract test updated: a second thread's multipart submit now
  succeeds instead of `invalid_argument`.

## [0.17.1] - 2026-09-07

Version pin for the bindings performance campaign; no public interface
change. Contains the STREAM/per-message cost work landed since 0.17.0:

### Fixed

- `zlink_close` drains a transient in-flight public-API admission before
  reporting `CLOSE_BUSY` (poller-thread race).
- Invalid send flags now fail with `EINVAL` as the errors chapter specifies
  (previously `ENOTSUP`).

### Performance

- STREAM raw engine no longer prepares gather output it cannot use; TLS
  lookups use the initial-exec model; the socket's public receive path takes
  two locks instead of three and uses a non-recursive mutex; the pipe's
  `activate_read` handling no longer takes `_out_sync`; `pipe_t::_in_active`
  and `_state` are atomics so the command owner and the I/O thread do not
  share a lock for them (S-1, S-2, S-4, S-9, S-10, S-11, S-12).

### Removed

- Phase 3 cleanups with no behaviour change: STREAM socket and asio engine
  dead paths, pipe/session and socket_base duplication, API/registry/
  transport/option helpers (R1–R9, R7/R11), ~2,700 lines net.

## [0.17.0] - 2026-09-06

Baseline of the 0.17 line. Public disconnect/unbind drains the socket's
queued commands under the API lock before removing the endpoint; a received
peer weight has one owner (the pipe owner command); Core tests are
interface-based (integration/contract executables use only the public C API,
linking the shared library).
