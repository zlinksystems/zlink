[English](./bindings-rust-1.34.4.md) | [한국어](./bindings-rust-1.34.4.ko.md)

# ZLink Rust binding 1.34.4 릴리스 노트

Core 1.34.4를 사용합니다. 마지막 릴리스는 1.34.3입니다. binding의 코드는 바뀌지 않았고 Core만 바뀌었습니다.

## Core 1.34.4

- 연결 시 peer weight 알림 처리를 바로잡았습니다(#1311).
- `ROUTER`–`ROUTER` count `2` 연결 종료 시 수신 순서와 ZMP §4.1, `zlink_close` 스펙을 정리했습니다(#1346, #1301).

자세한 내용은 [Core 1.34.4 릴리스 노트](./core-1.34.4.ko.md)에 있습니다.

## 알려진 문제

- 마지막 part를 뺀 앞 part들의 합이 받는 HWM을 넘는 메시지는, 보내기가 성공해도 받는 쪽이 받지 못하고 그 연결의 뒤 메시지도 막힙니다. 한 part로 보내거나 받는 HWM을 키웁니다.
- 원시 파일 디스크립터 폴링(`Poller::add_fd`, `Poller::modify_fd`, `Poller::remove_fd`, `PollEvent::fd`, `PollItem`, `poll`)은 Unix에서만 사용할 수 있습니다.
