[English](./bindings-rust-1.34.5.md) | [한국어](./bindings-rust-1.34.5.ko.md)

# ZLink Rust binding 1.34.5 릴리스 노트

Core 1.34.5를 사용합니다. 마지막 릴리스는 1.34.4입니다. binding의 코드는 바뀌지 않았고 Core만 바뀌었습니다.

## Core 1.34.5

- 소켓을 닫을 때 `ZLINK_OPT_LINGER`를 주었는데도 마지막에 보낸 메시지가 상대에게 닿지 않을 수 있던 문제를 고쳤습니다. accept한 쪽과 connect한 쪽이 모두 소켓의 현재 `ZLINK_OPT_LINGER` 값을 따릅니다(#1408).
- 연결이 아주 많이 몰리면 자동 HWM을 다시 계산하느라 접속과 종료가 느려지던 문제를 고쳤습니다. 예산이 부족해도 연결마다 전체를 다시 계산하지 않습니다(#1407, #1414).

자세한 내용은 [Core 1.34.5 릴리스 노트](./core-1.34.5.ko.md)에 있습니다.

## 알려진 문제

- 마지막 part를 뺀 앞 part들의 합이 받는 HWM을 넘는 메시지는, 보내기가 성공해도 받는 쪽이 받지 못하고 그 연결의 뒤 메시지도 막힙니다. 한 part로 보내거나 받는 HWM을 키웁니다.
- 원시 파일 디스크립터 폴링(`Poller::add_fd`, `Poller::modify_fd`, `Poller::remove_fd`, `PollEvent::fd`, `PollItem`, `poll`)은 Unix에서만 사용할 수 있습니다.
