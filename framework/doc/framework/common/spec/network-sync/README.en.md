# Network sync

[Spec table of contents](../server/README.en.md)

Network sync is the contract of a plugin that aligns the screens of multiple clients to the same match time in a server-authoritative real-time match. A server plugin and a client connector plugin form a pair. [wire v1](../../../../../../plugins/network-sync/protocol/README.md) owns the wire definition between the two plugins.

| Document | Scope |
|---|---|
| [01. Scope and architecture](01-scope-and-architecture.en.md) | What is defined and what is not, architecture |
| [02. Time synchronization](02-time-synchronization.en.md) | RTT measurement, sample rules, delay and jitter estimation |
| [03. Timeline anchor](03-timeline-anchor.en.md) | Anchor fields, epoch, server tick estimation |
| [04. Tick loop](04-tick-loop.en.md) | Tick numbers, wake-up, execution budget, Spot registration |
| [05. Input and snapshot](05-input-and-snapshot.en.md) | Input acceptance order, deciding tick inputs, snapshot |
| [06. Prediction and rollback](06-prediction-and-rollback.en.md) | Input target tick, tick rate adjustment, interpolation, prediction and rewind |
| [07. Lag compensation](07-lag-compensation.en.md) | Display-time validation, failure policy, past state record |
| [08. Reconnect](08-reconnect.en.md) | Disconnect, reattach, action number resume |
| [09. Overload and late actions](09-overload-and-late-actions.en.md) | Resynchronization, late one-shot action policy, metrics |
| [10. Techniques and coverage](10-techniques-and-coverage.en.md) | Adopted, excluded, required, and deferred per technique, implementation location and status, start conditions, lower and upper layer |
| [11. Public interface](11-public-interface.en.md) | Signature, call timing, and errors of the server game contract, Spot, options, callbacks, session connection, the client public surface, and the optional interfaces (delta, area of interest), with a minimal usage example |
| [12. Delta snapshot](12-delta-snapshot.ko.md) (Korean only) | Base, selection, wire, and recovery of delta snapshots that send only changed state (proposal) |
| [13. Area of interest](13-area-of-interest.ko.md) (Korean only) | Area of interest that sends a different state to each receiver (proposal) |

## Transport used

Network sync currently runs on the STREAM of [Stream Connector](../stream-connector/README.en.md).
