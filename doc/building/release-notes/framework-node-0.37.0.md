[English](./framework-node-0.37.0.md) | [한국어](./framework-node-0.37.0.ko.md)

# ZLink Node Framework 0.37.0 Release Notes

## Behavior changes

- Aligns admission for a Session–Actor binding whose relocation seal has timed out with Session and Actor binding §8.1. (#1827)
- RouteMesh status peer lists now remove unadmitted peers whose Location descriptors have expired on the first successful Store read, while keeping admitted peers until disconnect and preserving the last successful read judgment during Store read failures, matching Runtime monitoring §5 and §11. (#1834)
- Aligns drain ordering for STREAM sessions not scoped to a RouteMesh with Host relocation §14. (#1823)
- Tracks active Actor slots per STREAM session so `submitReply` checks slot ownership in O(1) time instead of scanning all server bindings. (#1841)
- Calling `leaveActor` inside a remote Join's `onJoinedActor` is now supported, matching Spot membership §4.1. (#1847)
