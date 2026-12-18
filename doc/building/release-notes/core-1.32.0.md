[English](./core-1.32.0.md) | [한국어](./core-1.32.0.ko.md)

# libzlink 1.32.0 release notes

## Changes

- STREAM unreliable submits work on INPROC routes too, within the 890 B unreliable body limit (#30).
- The Core I/O thread runs one due timer between Asio handlers, so timers and mailbox commands keep progressing under a busy socket (#29).
- WRITABLE waiters are woken in FIFO order only while their target has room, sized in accounted bytes; credit and correlation waiters wait in separate FIFOs (#56).
- A refused `DONTWAIT` SEND or REQUEST takes the socket's public-API sync once (#56).
- Auto-HWM extends a plan whose automatic directions have mixed roles at attach instead of recalculating it in full (#26).
- A timed REPLY whose progress wait expired registers `POLLOUT` recovery before returning `EAGAIN` (#25).
- A multi-part ROUTER `zlink_reply()` whose last part hits the byte HWM waits for credit within `SNDTIMEO` and resubmits the whole record instead of ending with `EIO` (#56).
- WebSocket read completions are bounded so a kqueue drain shutdown finishes, and the WebSocket read executor builds with MSVC (#29).

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
