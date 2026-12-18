[English](./framework-java-0.36.1.md) | [한국어](./framework-java-0.36.1.ko.md)

# ZLink Java·Kotlin Framework 0.36.1 Release Notes

Framework 0.36.1 uses the Java binding 1.30.0 and Core 1.30.0. It is a patch release on top of 0.36.0 with one fix.

## Upgrading from 0.35.x

- When upgrading from 0.35.x, follow the [0.36.0 public API changes](./framework-java-0.36.0.md#public-api-changes) (connector message size options removed, #6793).

## Fixes

- A fixed MeshNode RID claim inside its normal release wait (MeshNode §3.3) is logged at INFO ("Startup descriptor publication waits for the fixed RID release wait") instead of as an unconfirmed publication WARNING with a stack trace. A publication the Store did not confirm is still a WARNING. (#401)

## Install

```kotlin
dependencies {
    implementation("systems.zlink:zlink-framework-core:0.36.1")
    implementation("systems.zlink:zlink-http-client:0.36.1")
}
```

The release tag is [`framework-java/v0.36.1`](https://github.com/zlink-systems/zlink/releases/tag/framework-java%2Fv0.36.1).
