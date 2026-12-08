use std::ptr;

use crate::contracts::core::context::Context;
use crate::contracts::errors::errors::{ConfigError, RecvError, RecvResult};
use crate::contracts::messaging::message::RoutingId;
use crate::contracts::sockets::stream_socket::{StreamPacket, StreamSocket};
use crate::runtime::errors::native_errors::check_recv_rc;
use crate::runtime::native::ffi;

use super::SocketInner;

impl StreamSocket {
    pub(crate) fn new(ctx: &Context) -> Result<Self, ConfigError> {
        Ok(Self {
            inner: Box::new(SocketInner::create(
                ctx,
                ffi::zlink_socket_type_t::ZLINK_SOCKET_STREAM,
            )?),
        })
    }
}

pub(crate) fn stream_inner(socket: &StreamSocket) -> &SocketInner {
    &socket.inner
}

impl SocketInner {
    pub(crate) fn recv_stream_packet(
        &self,
        out: &mut StreamPacket,
        flags: u32,
    ) -> Result<bool, RecvError> {
        let handle = self.handle;
        let mut rid = ptr::null();
        out.prepare_receive()
            .map_err(|error| RecvError::new(RecvResult::InternalError, error.internal_errno()))?;
        let (header, body) = out.receive_buffers();
        let rc = unsafe {
            ffi::zlink_stream_recv_packet(handle, &mut rid, header.raw_mut(), body.raw_mut(), flags)
        };
        if rc == RecvResult::NoData as i32 {
            return Ok(false);
        }
        if rc != 0 {
            return Err(check_recv_rc(rc).expect_err("failed packet receive"));
        }
        if rid.is_null() {
            return Err(RecvError::new(RecvResult::InternalError, libc::EPROTO));
        }
        out.mark_received(unsafe { RoutingId::from_raw(*rid) });
        Ok(true)
    }
}
