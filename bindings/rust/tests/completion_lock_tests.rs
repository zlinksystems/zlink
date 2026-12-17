// SPDX-License-Identifier: MPL-2.0

#[test]
fn completion_path_has_no_exclusion_or_turn_waits() {
    macro_rules! sources {
        ($($path:literal),*) => { [$(($path, include_str!(concat!("../src/", $path)))),*] };
    }
    let mut result_parks = 0;
    let mut violations = Vec::new();
    for (path, source) in sources!(
        "internal/completion_state.rs",
        "internal/mod.rs",
        "native/ffi.rs",
        "runtime/messaging/mod.rs",
        "contracts/sockets/dealer_socket.rs",
        "contracts/sockets/router_socket.rs",
        "contracts/sockets/stream_socket.rs",
        "runtime/sockets/socket/router.rs",
        "runtime/sockets/socket/dealer.rs",
        "runtime/sockets/socket/pair.rs",
        "runtime/sockets/socket/stream.rs",
        "runtime/sockets/socket/mod.rs",
        "runtime/errors/native_errors.rs",
        "internal/handle_storage.rs",
        "internal/routed_handle.rs",
        "contracts/eventing/poller.rs",
        "contracts/messaging/operations.rs",
        "contracts/messaging/received.rs",
        "runtime/eventing/poller.rs",
        "runtime/sockets/socket/socket_inner_runtime.rs",
        "runtime/messaging/operations/send_ops.rs",
        "runtime/messaging/operations/routed_async.rs",
        "runtime/messaging/completion_owner.rs"
    ) {
        let mut result_wait = false;
        for (index, line) in source.lines().enumerate() {
            if line == "mod tests {" || line == "mod writable_wait_tests {" {
                break;
            }
            let code = line.split("//").next().unwrap().trim();
            if line.starts_with("    fn ") || line.starts_with("    pub") {
                result_wait = path == "runtime/messaging/completion_owner.rs"
                    && line.starts_with("    fn wait_for_result(");
            }
            if result_wait && code == "thread::park();" {
                result_parks += 1;
                continue;
            }
            if path == "internal/handle_storage.rs"
                && matches!(
                    code,
                    "use std::sync::{Arc, Mutex};"
                        | "pub(crate) thread_name_prefix: Mutex<String>,"
                )
            {
                continue;
            }
            let code = code.replace(".unpark()", "");
            for token in [
                "arc_swap",
                "atomic_take",
                "atomic_wait",
                "Mutex",
                "RwLock",
                "Condvar",
                "parking_lot",
                "mpsc",
                ".recv()",
                ".lock(",
                "Barrier",
                "thread::park",
                "park(",
                "park_timeout(",
                "block_on(",
                ".wait_timeout(",
                "Semaphore",
                ".join(",
                "spin_loop",
                "yield_now",
                "thread::sleep",
                ".recv_timeout(",
                ".wait_while(",
            ] {
                if code.contains(token) {
                    violations.push(format!("{path}:{} {token}", index + 1));
                }
            }
        }
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
    assert_eq!(result_parks, 1);
}
