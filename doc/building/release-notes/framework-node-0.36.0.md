[English](./framework-node-0.36.0.md) | [한국어](./framework-node-0.36.0.ko.md)

# ZLink Node.js Framework 0.36.0 Release Notes

Framework 0.36.0 uses the Node.js binding 1.30.0 and Core 1.30.0.

## Distribution

- The linux-x64 and win-x64 Framework tgz packages include the UDP issuer and connect token addon. (#6609)
- UDP (experimental, not supported): it moves to a QUIC-based transport in 0.37.0. For now one `udp://` listener accepts up to 64 concurrent connections, and the 65th is rejected at once (#6819).

## Defect Fixes

- A relocation batch completes when its final unit succeeds. (#6656)

## Performance

- RouteMesh status reads reuse the existing peer and channel projections when the public state has not changed. (#6629)

## Connect Token Verification

- `ZLinkConnectTokens` exposes `tryVerify(token: Uint8Array, clientId: bigint): ZLinkConnectTokenClaims | undefined;` for STREAM connect-token verification. (#6566)

## Source Builds

- The Node.js Framework resolves generated wire files under `framework/runtime/wire`; if the directory is missing, it directs users to run `scripts/wire/fetch-wire.sh`. (#6603)

## Install

```bash
npm install @zlink-systems/framework@0.36.0 @zlink-systems/http-client@0.36.0
```

The release tag is [`framework-node/v0.36.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-node%2Fv0.36.0).

## Behavior Change Candidates

- No confirmed public API breaking change was identified. #6656 treats a relocation batch whose final unit succeeds as complete. Code that relied on the earlier failure result may observe a behavior change; this is a correction to the success case.
- #6609 adds the native addon and issuer to the package assets. Compatibility with deployments that place native files separately is not confirmed.
