[English](./framework-node-0.37.0.md) | [한국어](./framework-node-0.37.0.ko.md)

# ZLink Node.js Framework 0.37.0 Release Notes

## Upgrading from 0.36.x

- **0.36.x servers and 0.37.0 servers do not connect to each other.** The format that servers exchange is now protobuf. Do not replace servers one at a time with both versions running. Stop every 0.36.x server, then start the 0.37.0 servers. (#66)
- If any Actor or Spot creation was in progress, start the 0.37.0 servers after that creation's deadline plus five minutes. Creation results and relocation data left in the store in the previous format are not converted, and reading them ends in an error. (#66)

## Behavior Changes

- The `@zlink-systems/framework-codec-protobuf/framework` entry point and its `createZlinkProtobufEnvelopeCodec` factory were removed. Use protobufjs-generated message classes to select the built-in Framework codec. For Protobuf replies, pass the generated reply class to `submit` or `yield`. Stream connector exports remain available from the package root. (#114)
