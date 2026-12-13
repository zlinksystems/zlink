[English](./core-1.31.0.md) | [한국어](./core-1.31.0.ko.md)

# libzlink 1.31.0 릴리스 노트

## 변경

- STREAM unreliable 전송이 UDP와 함께 TCP, TLS, WebSocket, secure WebSocket, IPC 경로에서 연결별 공유 unreliable queue를 사용합니다(#38, #6860, #6861).
- 매 send마다 `getpid()`를 호출하지 않습니다. fork generation counter로 자식 프로세스가 상속한 runtime 객체를 판별합니다(#25).
- 닫힌 대형 메시지 body를 크기 구간별로 스레드 내에서 재사용합니다(#25).
- STREAM monitor readiness가 INPROC peer마다 `CONNECTION_READY` edge 하나를 보고하고 연결 해제 뒤에도 정확한 수를 게시합니다(#30).
- command drain 중에도 blocking receive의 wakeup을 유지하고, 읽기 가능한 Core Poller primary만 확인 응답합니다(#14, #6848).
- 거부된 record가 다시 들어갈 수 있을 때 low-water mark 아래에서도 byte-credit 대기자를 깨웁니다(#110).
- session pipe가 쓰기를 거부하는 동안 STREAM byte stream 읽기를 멈춰 receive backpressure를 유지합니다(#85).
- 빈 pipe 예외를 포함해 decoder admission을 한 번만 결정합니다(#171).
- routing ID 복구 뒤 backpressure 상태였던 raw REPLY에 `POLLOUT`을 다시 알립니다(#102).
- probe와 close/context termination 경로를 포함해 accepted ROUTER session이 READY까지 진행되도록 합니다(#57, #5306).

## 알려진 문제

- macOS Intel(x86_64): drain 중 STREAM WebSocket을 종료하면 멈출 수 있습니다(1.30.0부터). 수정될 때까지 macOS x86_64 release runner에서는 `test_stream_packet_progress`를 건너뜁니다(#29). Linux x64·ARM64에서는 그대로 돕니다.

## 호환성

공개 API·ABI 변경은 없으며 linker SOVERSION 0을 유지합니다.
