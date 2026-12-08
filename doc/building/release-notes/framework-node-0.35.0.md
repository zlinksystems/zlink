[English](./framework-node-0.35.0.md) | [한국어](./framework-node-0.35.0.ko.md)

# ZLink Node.js Framework 0.35.0 Release Notes

Framework 0.35.0 uses the Node.js binding 1.27.0 and Core 1.27.0.

## Compatibility Changes

- Actor saved work uses the shared `ZLinkFrameworkMultipart` payload. The Node.js reader accepts the earlier Node.js JSON and .NET frame formats, but older readers do not accept the new payload; do not mix Framework versions during relocation. (#4789, #6457)
- The Redis Location and Relocation providers use a 5,000 ms operation timeout when `operationTimeoutMs` is omitted. An explicitly configured value is unchanged. (#5797, #6305)

## Behavior Changes

- STREAM login admission limits concurrent authentication per node. When admission is full, the server returns an unavailable error with a retry delay, and the connector retries the same request within `maxAdmissionWait`; the second stage adds the server and connector queue behavior. (#4546, #5567, #5963)
- After a same-process owner lease reclaim, the host admits new work only after the new owner descriptor has been published. (#3877, #5565)
- A cross-node Actor Join on an Actor with relocation disabled fails at the source with `Rejected`, before remote admission. (#5593, #5612)
- An Instance Spot one-way send waits for a `Creating` Spot to become `Ready`; the send has no activation deadline, while a request still uses its request deadline. (#4546, #6259)
- A remote Actor Join preparation remains valid until the target's default request timeout after `Accepted`, rather than for a fixed interval from preparation start. (#4789, #6315)
- `ZLinkSession.close()` resolves after the closed record is written when called outside that session's handler turn. Inside its own turn, it starts closing without waiting for that turn to finish. (#5996, #6296)
- A Spot Close that joins an in-progress Close receives that Close's result, and its registration remains until the result is settled. (#5947, #6235)
- In-memory Location Store Entry Spot claims follow the same cross-kind result as the provider: a conflicting claim returns `TypeMismatch`. (#4046, #5470)

## Defect Fixes

- The owner commit writes the aggregate relocation phase as `committed` in the same Store compare-and-set, so readers do not observe the new owner with a `Prepared` phase. (#4718, #5413)
- SpotWide relocation records phase changes once on the representative authority and validates target members against the versions sealed in the relocation inventory. (#4718, #5760)
- Releasing an ended owner now uses the descriptor policy of the node that will create the next incarnation, rather than the requesting node's policy. (#5553, #5569)
- A STREAM session creation failure is settled once for that connection, reported through the runtime logger and message flow, and closes only that connection. (#5394, #5574)
- Node applies the 1,024-byte application metadata limit to the sum of field 13 values in both envelope and packed-frame paths. (#4752, #5685)
- Node delivers application records that Core returns from a route after that route has ended, when the records belong to its admitted generation. (#5431, #5687)
- A PerActor User Spot relocation no longer carries the enclosing Spot's application timers to the target. (#5475, #5686)
- Host shutdown waits for an in-progress Spot discard to finish before closing its backend. (#5655, #5736)
- Instance Spot messages received during relocation are saved as activation work and replayed by the target. (#5739, #5777)
- Relocation staging accepts an Instance Spot Follow command from the committed target fence. (#5846, #5924)
- A deferred remote Join reports the original Join operation ID in the target's `Accepted` completion. (#5797, #6013)
- A deferred remote Join whose authority remains unsettled at the host stop deadline completes as `Unavailable` at the source. (#5797, #5976)
- Standalone Actor relocation hashes the source authority payload for its commit. Aggregate commits reject a preserved participant whose owner location differs from the target, without partially updating the aggregate. (#5354, #6253, #6421)
- Aggregate and NewOwner commits check Store version, target owner lease, and capacity without rechecking the live target descriptor after preparation. (#5354, #6344)
- A deferred Join's accepted terminal result and its dispatch diagnostic are recorded before the telemetry lease is retired during shutdown. (#6024, #6091)
- Membership epochs are compared only within the same owner tenure; Node rejects transfer and leave operations from a different tenure before comparing epoch values. (#5958, #5964)
- Ready Instance Spot one-way Message Follow uses the shared command 55 protocol path. (#5452, #6221)

## Performance Improvements

- Actor Message Follow IDs use a process prefix and counter, removing per-message random ID generation. (#4705, #5411)
- The service-wire integer codec uses `Number` and `DataView`; the reported Node runtime benchmark increased by 6.2%. (#4705, #5780)
- Bound Session pushes reuse the projection when the binding and route are unchanged. (#5447, #5542)
- Redis Location scripts use `EVALSHA` and fall back to `EVAL` only after `NOSCRIPT`, reducing repeated script uploads. (#5458, #5564)
- Runtime diagnostics from I/O and relocation paths are delivered through a worker, so a slow stderr sink does not block the main event loop. (#5996, #6106)

## Known Limitations

- In a 1 Mbps reliable transfer test with a 64 KiB payload split into four blocks, 5% packet loss produced a median receipt-only completion time of 1.633–1.656 times the 2.097152-second theoretical baseline across 200–250 ms retransmission intervals and three seeds. (#3816)

## Install

```bash
npm install @zlink-systems/framework@0.35.0 @zlink-systems/http-client@0.35.0
```

The release tag is [`framework-node/v0.35.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-node%2Fv0.35.0).

The `zlink-node-examples` mirror follows `main` for this release, not the `v0.35.0` tag tree: the tag tree pinned a stale tutorial lockfile (fixed in #6571), so the Node examples mirror is built from `main`.
