[English](./framework-node-0.38.0.md) | [한국어](./framework-node-0.38.0.ko.md)

# ZLink Node.js Framework 0.38.0 Release Notes

## Behavior Changes

- The `@zlink-systems/framework-codec-protobuf/framework` entry point and its `createZlinkProtobufEnvelopeCodec` factory were removed. Use protobufjs-generated message classes to select the built-in Framework codec. For Protobuf replies, pass the generated reply class to `submit` or `yield`. Stream connector exports remain available from the package root. (#114)
