[English](./core-1.32.0.md) | [한국어](./core-1.32.0.ko.md)

# libzlink 1.32.0 릴리스 노트

## 변경

- STREAM unreliable 제출이 INPROC 경로에서도 동작합니다. unreliable 본문 한도 890 B 안에서 큐에 넣습니다(#30).
- Core I/O thread가 Asio handler 사이에 만료된 timer를 하나씩 실행합니다. 그래서 socket이 바빠도 timer와 mailbox command가 계속 진행됩니다(#29).
- WRITABLE 대기자는 대상에 자리가 있는 만큼만 FIFO 순서로 깨어납니다. 자리는 계산된 바이트로 셉니다. credit 대기자와 correlation 대기자는 따로 기다립니다(#56).
- 거부된 `DONTWAIT` SEND·REQUEST는 socket의 public-API sync를 한 번만 잡습니다(#56).
- Auto-HWM은 자동 방향의 역할이 섞인 plan을 attach 때 전체를 다시 계산하지 않고 이어서 확장합니다(#26).
- 진행 대기가 만료된 시간 제한 REPLY는 `EAGAIN`을 돌려주기 전에 `POLLOUT` 회복을 등록합니다(#25).
- 여러 조각으로 된 ROUTER `zlink_reply()`의 마지막 조각이 바이트 HWM에 걸리면 `EIO`로 끝나지 않습니다. `SNDTIMEO` 안에서 credit을 기다린 뒤 record 전체를 다시 냅니다(#56).
- WebSocket read completion에 상한을 두어 kqueue drain 종료가 끝납니다. WebSocket read executor는 MSVC에서도 빌드됩니다(#29).

## 호환성

공개 API와 ABI 변경은 없습니다. linker SOVERSION은 0 그대로입니다.
