[English](./bindings-java-1.33.1.md) | [한국어](./bindings-java-1.33.1.ko.md)

# ZLink Java binding 1.33.1 release notes

Uses Core 1.33.0. The previous release was 1.32.0. The binding code is the same as in 1.32.0; only Core changed. 1.33.0 was not released: its pre-release tests failed and it was not published to Maven Central. The binding code and Core are the same in both numbers; only tests changed.

We recommend this version for every process that answers requests with a ROUTER.

## Fixed (Core 1.33.0)

- **A late reply could become the result of a different request.** Before, a late reply could go to another connection that used the same routing ID, and a different request waiting there could receive it as its own result. A reply now goes only over the connection pair that carried its REQUEST (#56).
- **Upgrade the replying side.** Upgrading only the requesting side does not fix it. The wire format is unchanged.

## Behavior changes

No public declarations were removed and no signatures changed.

- A reply token ends together with the connection pair that carried its REQUEST. A later reply fails with `NOT_FOUND`, and one submitted while the pair is ending, or that meets the end during submission, fails with `NOT_CONNECTED`. Neither waits for the peer to reconnect, and submitting again does not succeed.

See the [Core 1.33.0 release notes](./core-1.33.0.md) for details.

## Known issues

- When connecting ROUTER sockets to each other, the queue limit is larger than planned for about the first 3 seconds (#495).
- A server that sends received messages back out can use more peak memory than the same server on libzmq (#497).
