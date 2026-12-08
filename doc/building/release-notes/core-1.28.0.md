[English](./core-1.28.0.md) | [한국어](./core-1.28.0.ko.md)

# libzlink 1.28.0 release notes

## Changes

- A backpressured `DONTWAIT` SEND with both `user_context_` and `completion_id_out_` set to NULL does not reserve a completion slot or register a WRITABLE wait token; it still returns `ZLINK_SUBMIT_BACKPRESSURED` with `EAGAIN` (#6637).

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
