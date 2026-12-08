[English](./framework-node-0.35.1.md) | [한국어](./framework-node-0.35.1.ko.md)

# ZLink Node.js Framework 0.35.1 Release Notes

Framework 0.35.1 uses the Node.js binding 1.27.0 and Core 1.27.0.

## Verification and Internal Changes

- A virtual-time test checks that an Actor Restore request arriving after preparation expiry ends the source Join with `Unavailable`. (#6572, #6573)
- The cross-language test host has its Entry Spot Join handler restored. Production code is unchanged. (#6578)

## Install

```bash
npm install @zlink-systems/framework@0.35.1 @zlink-systems/http-client@0.35.1
```

The release tag is [`framework-node/v0.35.1`](https://github.com/zlink-systems/zlink/releases/tag/framework-node%2Fv0.35.1).
