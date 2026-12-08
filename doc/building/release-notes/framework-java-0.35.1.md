[English](./framework-java-0.35.1.md) | [한국어](./framework-java-0.35.1.ko.md)

# ZLink Java·Kotlin Framework 0.35.1 Release Notes

Framework 0.35.1 uses the Java binding 1.27.0 and Core 1.27.0.

## Verification and Internal Changes

- A deterministic test checks that an Actor Restore request arriving after preparation expiry ends the source Join with `Unavailable`. (#6572, #6573)
- The cross-language test host has its Entry Spot Join handler restored. Production code is unchanged. (#6578)

## Install

```kotlin
dependencies {
    implementation("systems.zlink:zlink-framework-core:0.35.1")
    implementation("systems.zlink:zlink-http-client:0.35.1")
}
```

The release tag is [`framework-java/v0.35.1`](https://github.com/zlink-systems/zlink/releases/tag/framework-java%2Fv0.35.1).
