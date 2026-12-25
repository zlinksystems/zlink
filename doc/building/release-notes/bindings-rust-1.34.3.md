[English](./bindings-rust-1.34.3.md) | [한국어](./bindings-rust-1.34.3.ko.md)

# ZLink Rust binding 1.34.3 release notes

Uses Core 1.34.3. The previous release is 1.34.2. This release adds Windows x64 build support and bundles Core 1.34.3 native libraries in the release archive. **Check the two Core 1.34.3 result-code changes below when updating.**

## Added and changed (Rust binding)

- Added Windows x64 build and CI test support (#963).
- The release archive now bundles verified Core 1.34.3 native libraries for `linux-x86_64` (`libzlink.so` and versioned sonames) and `windows-x86_64` (`bin/zlink.dll`, `bin/libcrypto-3-x64.dll`, `bin/libssl-3-x64.dll`, and `lib/zlink.lib`), so `build.rs` picks them up automatically without setting `ZLINK_RUST_NATIVE_DIR` (#1198).
- On Windows, add `native/windows-x86_64/bin` (the directory containing `zlink.dll`) to `PATH` when running a program. If overriding with an external Core package, set `ZLINK_RUST_NATIVE_DIR` to the unpacked Core package or a directory containing both `zlink.dll` and `zlink.lib`.

## Behavior and result-code changes (Core 1.34.3)

- A waiting `zlink_request()` ends with `ZLINK_SUBMIT_NOT_FOUND` as soon as another thread removes its target with `zlink_disconnect_rid()` or `zlink_disconnect()`. Before, it could wait until `ZLINK_OPT_SNDTIMEO` passed or end with `ZLINK_SUBMIT_NOT_CONNECTED` (#56).
- A STREAM send with `ZLINK_SEND_FLAGS_NONE` to a RID whose connection is gone returns `ZLINK_SUBMIT_NOT_CONNECTED` immediately instead of waiting for `SNDTIMEO` and returning `ZLINK_SUBMIT_BACKPRESSURED` (#1023).

The [Core 1.34.3 release notes](./core-1.34.3.md) have the full list, including connection close order, wait/disconnect handling, inproc lifecycle, Windows signaler notification draining, and PUB/SUB receive performance updates.

## Known issues

- When the parts before the last one already exceed the receive HWM, the send succeeds but the receiver does not receive the message, and later messages on that connection are blocked too. Send the data as one part, or raise the receive HWM.
- Raw file descriptor polling (`Poller::add_fd`, `Poller::modify_fd`, `Poller::remove_fd`, `PollEvent::fd`, `PollItem`, `poll`) is available on Unix only.
