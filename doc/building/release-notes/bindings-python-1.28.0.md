[English](./bindings-python-1.28.0.md) | [한국어](./bindings-python-1.28.0.ko.md)

# ZLink Python binding 1.28.0 release notes

Uses Core 1.28.0.

## Changes

- Moved asynchronous REQUEST handling, receive parts, `recv_into`/send, ROUTER replies, request submission, and completion draining to native code, and reduced call-format and dict-access overhead on the completion drain path, improving performance. The public API, exceptions, completion delivery order, and part lifetime are unchanged (#6618, #6625, #6635, #6654, #6655, #6662, #6668, #6685).

## Core 1.28.0 included

- A backpressured anonymous `DONTWAIT` SEND returns `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN` without reserving a completion slot or registering a WRITABLE wait token (#6637). Public API and ABI are unchanged.
