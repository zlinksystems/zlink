[English](./framework-cpp-0.35.1.md) | [한국어](./framework-cpp-0.35.1.ko.md)

# ZLink C++ Framework 0.35.1 Release Notes

Framework 0.35.1 uses the C++ binding 1.27.0 and Core 1.27.0.

## Defect Fixes

- If an Actor Restore request arrives after the target has removed the expired Join preparation, the source Join ends with `Unavailable`. (#6572, #6580)

## Verification and Internal Changes

- Ready command tests now live in a dedicated file and share the host relocation fixture. (#6579)
- The unused source Spot argument was removed from the Join completion path. The public API and wire format are unchanged. (#6583)
- Source Preserve aborted participant record construction is centralized in the Location codec. The public API and wire format are unchanged. (#6611)
- C++ templates use the published Framework 0.35.0. Some e2e scenarios now start a fresh deadline per scenario. (#6586)

## Install

Choose the Framework archive for your platform from the [GitHub Release](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.35.1).

The release tag is [`framework-cpp/v0.35.1`](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.35.1).
