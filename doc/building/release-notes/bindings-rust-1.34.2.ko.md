[English](./bindings-rust-1.34.2.md) | [한국어](./bindings-rust-1.34.2.ko.md)

# ZLink Rust binding 1.34.2 릴리스 노트

Core 1.34.2를 사용합니다. 마지막 릴리스는 1.34.1입니다. binding의 코드는 바뀌지 않았고 Core만 바뀌었습니다. **ROUTER를 쓰는 모든 앱에 업데이트를 권합니다.**

## 고친 것 (Core 1.34.2)

- 연결이 끝날 때 ROUTER가 assertion이나 메모리 오류로 프로세스를 끝낼 수 있던 문제를 고쳤습니다(#1069).
- 모니터가 끊김을 알린 뒤에 시작한 STREAM 보내기가 성공하고 메시지를 잃던 문제를 고쳤습니다. 이제 상대가 연결되어 있지 않다고 알립니다(#908).

전체 목록은 [Core 1.34.2 릴리스 노트](./core-1.34.2.ko.md)에 있습니다.

## 알려진 문제

- 마지막 part를 뺀 앞 part들의 합이 받는 HWM을 넘는 메시지는, 보내기가 성공해도 받는 쪽이 받지 못하고 그 연결의 뒤 메시지도 막힙니다. 한 part로 보내거나 받는 HWM을 키웁니다.
- 이 패키지에는 Core가 들어 있지 않습니다. [Core 1.34.2](https://github.com/zlinksystems/zlink/releases/tag/core%2Fv1.34.2)를 따로 받아, `libzlink.so`가 있는 `lib` 폴더를 빌드할 때는 `ZLINK_RUST_NATIVE_DIR`로, 실행할 때는 `LD_LIBRARY_PATH`로 알려 줍니다.
- Windows에서는 컴파일되지 않습니다. 1.32.0부터 1.34.1까지도 같습니다(#963).
