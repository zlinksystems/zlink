[English](./bindings-rust-1.34.1.md) | [한국어](./bindings-rust-1.34.1.ko.md)

# ZLink Rust binding 1.34.1 릴리스 노트

Core 1.34.1을 사용합니다. 마지막 릴리스는 1.34.0입니다.

## 고친 것 (Core 1.34.1)

- 앞의 메시지가 아직 남아 있을 때 여러 part의 메시지를 보내고 그 합이 보내는 HWM(큐의 byte 한도)보다 크면, 상대가 앞의 메시지를 모두 읽은 뒤에도 보내기나 답이 깨어나지 않을 수 있던 문제를 고쳤습니다(#56).
- 읽지 않은 메시지가 남아 있을 때 여러 part의 메시지가 도착하고 그 합이 받는 HWM보다 크면, 앞의 메시지를 모두 읽어도 그 메시지와 뒤 메시지를 받지 못하던 문제를 고쳤습니다. PUB/SUB에서는 본문이 한 part여도 났습니다(#56).

## 달라지는 동작

공개 선언의 제거나 시그니처 변경은 없습니다.

- **상대에게 자리가 나기를 기다리는 요청은 `admitted`와 `reply`를 모두 버렸을 때 취소되고, 그 요청은 보내지 않습니다.** 전에는 `admitted`만 버려도 취소되어 `reply`가 `Terminated`로 끝났습니다(#56).
- `admitted`만 버리면 `reply`가 보내기를 이어서 합니다. 요청이 나가려면 `reply`를 계속 await해야 합니다.
- `reply`만 버리면 전과 같이 `admitted`가 보내기를 이어서 하고, 답은 버립니다.

## 알려진 문제

- 마지막 part를 뺀 앞 part들의 합이 받는 HWM을 넘는 메시지는, 보내기가 성공해도 받는 쪽이 받지 못하고 그 연결의 뒤 메시지도 막힙니다. 한 part로 보내거나 받는 HWM을 키웁니다.
- 이 패키지에는 Core가 들어 있지 않습니다. [Core 1.34.1](https://github.com/zlinksystems/zlink/releases/tag/core%2Fv1.34.1)을 따로 받아, `libzlink.so`가 있는 `lib` 폴더를 빌드할 때는 `ZLINK_RUST_NATIVE_DIR`로, 실행할 때는 `LD_LIBRARY_PATH`로 알려 줍니다.
- Windows에서는 컴파일되지 않습니다. 1.32.0부터 1.34.0까지도 같습니다(#963).

어떤 크기가 해당하는지는 [Core 1.34.1 릴리스 노트](./core-1.34.1.ko.md)에 있습니다.
