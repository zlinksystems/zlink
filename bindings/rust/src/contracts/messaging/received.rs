use std::ffi::c_void;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use crate::contracts::errors::errors::{CloseError, RecvError, RecvResult};
use crate::contracts::messaging::message::{Message, RoutingId};

/// Opaque capability for replying to one ROUTER request.
#[derive(Clone)]
pub struct ReplyToken {
    owner: Arc<crate::internal::RouterOwnerTag>,
    value: u64,
}

impl ReplyToken {
    pub(crate) fn from_native(owner: Arc<crate::internal::RouterOwnerTag>, value: u64) -> Self {
        Self { owner, value }
    }

    pub(crate) fn owner_matches(&self, owner: &Arc<crate::internal::RouterOwnerTag>) -> bool {
        Arc::ptr_eq(&self.owner, owner)
    }

    pub(crate) fn value(&self) -> u64 {
        self.value
    }
}

impl PartialEq for ReplyToken {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value && Arc::ptr_eq(&self.owner, &other.owner)
    }
}

impl Eq for ReplyToken {}

impl Hash for ReplyToken {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.owner) as usize).hash(state);
        self.value.hash(state);
    }
}

impl std::fmt::Debug for ReplyToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplyToken")
    }
}

#[derive(Clone)]
pub(crate) struct ReceivedRoute {
    handle: *mut c_void,
    routed: Option<Arc<crate::internal::RoutedHandle>>,
    completion_owner: Arc<crate::internal::CompletionOwner>,
}

unsafe impl Send for ReceivedRoute {}

pub(crate) type ReceivedSendTarget = (
    *mut c_void,
    Option<Arc<crate::internal::RoutedHandle>>,
    Arc<crate::internal::CompletionOwner>,
    RoutingId,
);

/// A reusable received-message envelope.
pub struct Received {
    parts: Vec<Message>,
    routing_id: Option<RoutingId>,
    route: Option<ReceivedRoute>,
    reply_token: Option<ReplyToken>,
    route_generation: u64,
    pub(crate) receive_scratch: Vec<Message>,
    pub(crate) native_receive_scratch: crate::internal::NativeReceiveScratch,
}

impl Default for Received {
    fn default() -> Self {
        Self::empty()
    }
}

impl Received {
    pub fn empty() -> Self {
        Self {
            parts: Vec::new(),
            routing_id: None,
            route: None,
            reply_token: None,
            route_generation: 0,
            receive_scratch: Vec::new(),
            native_receive_scratch: crate::internal::NativeReceiveScratch::default(),
        }
    }

    pub(crate) fn replace_received_parts(&mut self, routing_id: Option<RoutingId>) {
        self.routing_id = routing_id;
        self.route = None;
        self.reply_token = None;
        self.route_generation = 0;
        std::mem::swap(&mut self.parts, &mut self.receive_scratch);
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn replace_router_parts(
        &mut self,
        handle: *mut c_void,
        routed: Arc<crate::internal::RoutedHandle>,
        completion_owner: Arc<crate::internal::CompletionOwner>,
        reply_owner: Arc<crate::internal::RouterOwnerTag>,
        routing_id: RoutingId,
        reply_token: u64,
        route_generation: u64,
    ) {
        self.route = Some(ReceivedRoute {
            handle,
            routed: Some(routed),
            completion_owner,
        });
        self.routing_id = Some(routing_id);
        self.reply_token =
            (reply_token != 0).then(|| ReplyToken::from_native(reply_owner, reply_token));
        self.route_generation = route_generation;
        std::mem::swap(&mut self.parts, &mut self.receive_scratch);
    }

    pub fn is_single_part(&self) -> bool {
        self.parts.len() == 1
    }
    pub fn routing_id(&self) -> Option<&RoutingId> {
        self.routing_id.as_ref()
    }
    /// Builds a reply. Submitting it requires a received request context.
    pub fn reply(&self) -> crate::ReplyOp<crate::Empty> {
        use crate::contracts::messaging::operations::ReplyOpStorage;
        match self.reply_target() {
            Some((routed, owner, routing_id, token)) => {
                ReplyOpStorage::router_reply_op(routed, owner, routing_id, token)
            }
            None => crate::ReplyOp {
                inner: Err(missing_context()),
                _state: std::marker::PhantomData,
            },
        }
    }

    /// Builds a send addressed to the source of this envelope.
    pub fn send(&self) -> crate::SendOp<crate::Empty, crate::Targeted> {
        use crate::contracts::messaging::operations::SendOpStorage;
        match self.send_target() {
            Some((_, Some(routed), owner, routing_id)) => {
                SendOpStorage::routed_send_op(routed, owner, routing_id)
            }
            Some((handle, None, owner, routing_id)) => {
                SendOpStorage::stream_send_to_op(handle, owner, routing_id)
            }
            None => crate::SendOp {
                inner: Err(missing_context()),
                _state: std::marker::PhantomData,
            },
        }
    }

    pub fn reply_token(&self) -> Option<ReplyToken> {
        self.reply_token.clone()
    }
    /// Opaque nonzero generation of the ROUTER route that delivered this
    /// record, or 0 when the record was not received from a ROUTER. Compare
    /// it only for equality with a [`crate::RouterRoute::route_generation`]
    /// from [`crate::RouterSocket::routes_snapshot`] for the same routing id.
    pub fn route_generation(&self) -> u64 {
        self.route_generation
    }
    pub fn parts(&self) -> &[Message] {
        &self.parts
    }
    pub fn first_part(&self) -> Result<&Message, RecvError> {
        self.parts.first().ok_or_else(recv_state_error)
    }
    /// Consumes the envelope and returns its only part, transferring ownership.
    /// Returns a receive error unless it holds exactly one part.
    pub fn single_part_or_throw(mut self) -> Result<Message, RecvError> {
        if !self.is_single_part() {
            return Err(recv_state_error());
        }
        Ok(self.parts.pop().expect("exactly one part"))
    }

    pub fn into_parts(mut self) -> Vec<Message> {
        std::mem::take(&mut self.parts)
    }
    pub fn close(mut self) -> Result<(), CloseError> {
        for part in &mut self.parts {
            part.close_now();
        }
        Ok(())
    }

    pub(crate) fn set_stream_send_context(
        &mut self,
        handle: *mut c_void,
        completion_owner: Arc<crate::internal::CompletionOwner>,
        routing_id: RoutingId,
    ) {
        self.route = Some(ReceivedRoute {
            handle,
            routed: None,
            completion_owner,
        });
        self.routing_id = Some(routing_id);
        self.route_generation = 0;
    }

    pub(crate) fn send_target(&self) -> Option<ReceivedSendTarget> {
        let route = self.route.as_ref()?;
        Some((
            route.handle,
            route.routed.clone(),
            Arc::clone(&route.completion_owner),
            *self.routing_id.as_ref()?,
        ))
    }

    pub(crate) fn reply_target(
        &self,
    ) -> Option<(
        Arc<crate::internal::RoutedHandle>,
        Arc<crate::internal::RouterOwnerTag>,
        RoutingId,
        ReplyToken,
    )> {
        let route = self.route.as_ref()?;
        let token = self.reply_token.clone()?;
        Some((
            route.routed.as_ref()?.clone(),
            token.owner.clone(),
            *self.routing_id.as_ref()?,
            token,
        ))
    }
}

pub(crate) fn recv_state_error() -> RecvError {
    RecvError::new(RecvResult::InvalidState, libc::EINVAL)
}

fn missing_context() -> crate::SubmitError {
    crate::SubmitError::new(crate::SubmitResult::InvalidArgument, libc::EINVAL)
}
