[English](./bindings-rust-1.34.3.md) | [한국어](./bindings-rust-1.34.3.ko.md)

# ZLink Rust binding 1.34.3 릴리스 노트

Core 1.34.3을 사용합니다. 마지막 릴리스는 1.34.2입니다. Windows x64 빌드 지원을 추가하고 릴리스 아카이브에 Core 1.34.3 네이티브 라이브러리를 함께 담았습니다. **업데이트 시 아래 Core 1.34.3 결과 값 변경 두 가지를 확인하세요.**

## 추가 및 바뀐 것 (Rust binding)

- Windows x64 빌드 및 CI 테스트 지원을 추가했습니다(#963).
- 릴리스 아카이브에 검증된 Core 1.34.3 네이티브 라이브러리(`linux-x86_64`의 `libzlink.so` 및 버전별 soname, `windows-x86_64`의 `bin/zlink.dll`, `bin/libcrypto-3-x64.dll`, `bin/libssl-3-x64.dll`, `lib/zlink.lib`)를 함께 담아, 이제 `ZLINK_RUST_NATIVE_DIR`를 따로 지정하지 않아도 `build.rs`가 자동으로 사용합니다(#1198).
- Windows에서 프로그램을 실행할 때는 `native/windows-x86_64/bin`(`zlink.dll`이 있는 폴더)을 `PATH`에 추가합니다. 외부 Core 패키지로 대체할 때는 `ZLINK_RUST_NATIVE_DIR`에 압축 해제한 Core 패키지 경로나 `zlink.dll`과 `zlink.lib`가 함께 있는 폴더를 지정합니다.

## 확인해야 할 동작 및 결과 값 변경 (Core 1.34.3)

- 다른 스레드가 `zlink_disconnect_rid()`나 `zlink_disconnect()`로 대상을 제거하면, 대기 중인 `zlink_request()`가 즉시 `ZLINK_SUBMIT_NOT_FOUND`로 끝납니다. 전에는 `ZLINK_OPT_SNDTIMEO`까지 기다리거나 `ZLINK_SUBMIT_NOT_CONNECTED`로 끝날 수 있었습니다(#56).
- 연결이 사라진 RID에 대해 `ZLINK_SEND_FLAGS_NONE`으로 호출한 STREAM send는 `SNDTIMEO`까지 기다린 뒤 `ZLINK_SUBMIT_BACKPRESSURED`를 반환하던 대신, 즉시 `ZLINK_SUBMIT_NOT_CONNECTED`를 반환합니다(#1023).

연결 종료 순서, 대기·연결 해제 처리, inproc 수명 주기, Windows signaler 알림 비우기, PUB/SUB 수신 성능 갱신을 포함한 전체 목록은 [Core 1.34.3 릴리스 노트](./core-1.34.3.ko.md)에 있습니다.

## 알려진 문제

- 마지막 part를 뺀 앞 part들의 합이 받는 HWM을 넘는 메시지는, 보내기가 성공해도 받는 쪽이 받지 못하고 그 연결의 뒤 메시지도 막힙니다. 한 part로 보내거나 받는 HWM을 키웁니다.
- 원시 파일 디스크립터 폴링(`Poller::add_fd`, `Poller::modify_fd`, `Poller::remove_fd`, `PollEvent::fd`, `PollItem`, `poll`)은 Unix에서만 사용할 수 있습니다.
