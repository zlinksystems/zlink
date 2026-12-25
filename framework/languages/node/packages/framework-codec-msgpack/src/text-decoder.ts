// The bundler replaces the bare `TextDecoder` inside @msgpack/msgpack with this export, because the
// library constructs one when it loads. Nothing is written to the global object.
export { PlatformTextDecoder as TextDecoder } from '@zlink-systems/stream-wire';
