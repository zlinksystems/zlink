[English](./framework-java-0.36.0.md) | [한국어](./framework-java-0.36.0.ko.md)

# ZLink Java·Kotlin Framework 0.36.0 Release Notes

Framework 0.36.0 uses the Java binding 1.30.0 and Core 1.30.0.

## Distribution

- The Java Framework core JAR includes the linux-x64 and win-x64 UDP issuer. The loader extracts it from the JAR resource. Kotlin uses this behavior through the shared Java core JAR. (#6607)
- UDP (experimental, not supported): it moves to a QUIC-based transport in 0.37.0. For now one `udp://` listener accepts up to 64 concurrent connections, and the 65th is rejected at once (#6819).

## Performance

- RouteMesh status reads reuse the existing peer and channel projections when the public state has not changed. (#6596)

## Connect Token Verification

- `ZLinkConnectTokens` exposes `Optional<ZLinkConnectTokenClaims> tryVerify(byte[] token, long clientId);` for STREAM connect-token verification; the stream-node builder configures it with `connectTokenVerification(ZLinkConnectTokenVerificationOptions options);`. (#6560, #6584, #6600)

## Source Builds

- The Java build uses generated sources, schema, and golden files under `framework/runtime/wire`. The Windows build script runs `scripts/wire/fetch-wire.sh` before building. (#6605)

## Install

```kotlin
dependencies {
    implementation("systems.zlink:zlink-framework-core:0.36.0")
    implementation("systems.zlink:zlink-http-client:0.36.0")
}
```

The release tag is [`framework-java/v0.36.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-java%2Fv0.36.0).

## Public API Changes

- Removed `maxSendPayloadSize` and `maxReceivePayloadSize` from `ZLinkStreamConnectorOptions`, together with the constructors that took them as `int` arguments. The connector puts no limit on the size of a message; only the server `MaxMessageSize` limits message size (stream-connector common spec §4.7). Code that used these options on 0.35.x must remove them. (#6793, e621f9a79d)
- The same change removed the error code `ZLinkStreamErrorCode.FRAME_TOO_LARGE`, and `ZLinkStreamCompressionCodec.decompress(byte[] payload, int maxDecompressedSize)` became `decompress(byte[] payload)`. Decompressed results have no size limit either. (#6793)

## Behavior Change Candidates

- Apart from the connector size options removal above, no confirmed public API breaking change was identified. #6607 tries the issuer in this order: `ZLINK_UDP_NATIVE_DIR`, JAR resource, then `java.library.path`. Configurations with different native issuers in both the JAR and `java.library.path` should check compatibility.
- #6620 removes the send reservation gate in the Java binding and preserves the exception type for a multipart send on a closed socket. The pinned Java binding 1.30.0 includes this change; other user-visible error differences have not been confirmed.
