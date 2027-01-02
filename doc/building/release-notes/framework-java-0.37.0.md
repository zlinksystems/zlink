[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 Release Notes

## Public API Changes

- Adds `systems.zlink.framework.locations.ZLinkInMemoryLocationStore`, the official single-process in-memory `ZLinkLocationStore` provider for Java and Kotlin with monotonic store time, wall-clock-seeded initial counters, per-instance version prefixes, and amortized cleanup of expired entries and scan snapshots (Location Store §7.1).

## Behavior changes

- An Actor returning to its Entry Spot now waits for Entry Spot `onJoinedActor` to finish before processing its next message, matching Spot membership §4.1. (#1807)
- Aligns admission for a Session–Actor binding whose relocation seal has timed out with Session and Actor binding §8.1. (#1827)
- RouteMesh status peer lists now remove unadmitted peers whose Location descriptors have expired on the first successful Store read, while keeping admitted peers until disconnect and preserving the last successful read judgment during Store read failures, matching Runtime monitoring §5 and §11. (#1834)
- Calling `leaveActor` inside a remote Join's `onJoinedActor` is now supported, matching Spot membership §4.1. (#1847)
