[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 Release Notes

## Behavior changes

- An Actor returning to its Entry Spot now waits for Entry Spot `onJoinedActor` to finish before processing its next message, matching Spot membership §4.1. (#1807)
- A Session–Actor binding whose relocation seal has timed out now stops admitting new inbound and outbound messages and rejects new binds to the same Actor until disconnect completes, matching Session and Actor binding §8.1. (#1827)
- RouteMesh status peer lists now remove unadmitted peers whose Location descriptors have expired on the first successful Store read, while keeping admitted peers until disconnect and preserving the last successful read judgment during Store read failures, matching Runtime monitoring §5 and §11. (#1834)
