[English](./framework-node-0.37.0.md) | [한국어](./framework-node-0.37.0.ko.md)

# ZLink Node.js Framework 0.37.0 Release Notes

## Upgrading from 0.36.x

- **0.36.x servers and 0.37.0 servers do not connect to each other.** The format that servers exchange is now protobuf. You cannot replace servers one at a time with both versions running, so shut down every 0.36.x server normally and then start the 0.37.0 servers. The state that Actors and Spots hold in memory does not survive stopping every server. Your application must save the state it needs before the shutdown. (#66)
- Before the shutdown, stop new requests and wait until every Actor or Spot creation and relocation in progress has ended. Start the 0.37.0 servers five minutes after the latest deadline among all creation requests. Creation results, relocation data, and the first-message records of Instance Spots left in the store in the previous format are not converted, and reading them ends in an error. Creation results disappear from the store after those five minutes, and the rest within 24 hours. (#66)

## Behavior Changes

- The `@zlink-systems/framework-codec-protobuf/framework` entry point and its `createZlinkProtobufEnvelopeCodec` factory were removed. Use protobufjs-generated message classes to select the built-in Framework codec. For Protobuf replies, pass the generated reply class to `submit` or `yield`. Stream connector exports remain available from the package root. (#114)
