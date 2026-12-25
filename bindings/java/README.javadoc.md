# zlink Java Binding API Reference

This reference is generated from the public Java API in
`bindings/java/src/main/java/systems/zlink/contracts/`.

## Generate

```bash
cd bindings/java
./gradlew javadoc
```

Generated HTML entrypoint:

```text
bindings/java/build/docs/javadoc/index.html
```

## Scope

- Public contract packages under `systems.zlink.contracts`
- Socket option facades under `systems.zlink.contracts.sockets`
- Internal package (`systems.zlink.internal`) is excluded
- Runtime packages (`systems.zlink.runtime`) are excluded

## DONTWAIT send and completions

`Poller` accepts socket monitors as socket-kind sources for `POLLIN`; drain a
ready monitor with `SocketMonitor.recv(RecvFlags.DONT_WAIT)`.

`SendSubmitOperation.submit()` is the asynchronous convenience path. Each
native attempt uses DONTWAIT. Immediate admission completes the returned stage
without a SEND completion. If Core reports `BACKPRESSURED` with `EAGAIN`, Core
keeps no payload; it returns a nonzero wait token associated with the target and
user context. The Java binding retains the packet, waits for `POLLOUT`, drains
the completion queue through `NO_DATA`, and retries that packet only after the
matching `CompletionKind.WRITABLE` record arrives.

Asynchronous REQUEST uses the same wait-token admission path. On
`BACKPRESSURED`, the Java binding retains the request until its matching
`WRITABLE`, resubmits it, and then awaits the ordinary REQUEST reply or timeout
completion. `ZLINK_OPT_PENDING_MAX_MSGS` and `ZLINK_OPT_PENDING_MAX_BYTES` keep
their ABI values but are ignored.

## Native Library Loading

The Java binding loads the native zlink runtime from, in order:

1. `ZLINK_LIBRARY_PATH`, when set.
2. Packaged native resources, extracted to
   `<user.home>/.cache/zlink/native/<sha256>/` and reused by later runs while their
   content equals the packaged files. Set the environment variable
   `ZLINK_JAVA_NATIVE_CACHE` to replace `<user.home>/.cache/zlink/native`. If that
   directory is not writable, the resources are extracted to a new directory under
   `java.io.tmpdir`.
3. The JVM `System.loadLibrary("zlink")` fallback.

These override and fallback paths assume a trusted process environment. Do not
allow untrusted users to control `ZLINK_LIBRARY_PATH`, `ZLINK_JAVA_NATIVE_CACHE`,
the JVM library search path, the working directory, or the cache and temporary
directories used by a privileged process.

The runtime dependencies in the package, such as the OpenSSL libraries, are
extracted next to the zlink native library and are used only from there. Loading
fails with the name of the file when the package lacks one of them. With
`ZLINK_LIBRARY_PATH`, security-sensitive deployments should place required DLLs in
the same trusted directory as the zlink native library and control ownership and
write permissions for that directory.
