use super::*;

const DEFAULT_OPTION_BUFFER_SIZE: usize = 256;

/// Core's endpoint field is `char[256]`: reject NUL bytes and anything over 255
/// bytes here instead of letting Core truncate.
fn endpoint_cstring(addr: &str) -> Option<CString> {
    if addr.len() > 255 {
        return None;
    }
    CString::new(addr).ok()
}

impl crate::internal::SocketStorage {
    pub(crate) fn create(
        ctx: &crate::contracts::core::context::Context,
        typ: ffi::zlink_socket_type_t,
    ) -> Result<Self, ConfigError> {
        let handle = unsafe { ffi::zlink_socket(context_handle(ctx), typ) };
        if handle.is_null() {
            return Err(ConfigError::new(
                crate::contracts::errors::errors::ConfigResult::InvalidHandle,
                last_errno(),
            ));
        }
        let routed_handle = matches!(
            typ,
            ffi::zlink_socket_type_t::ZLINK_SOCKET_DEALER
                | ffi::zlink_socket_type_t::ZLINK_SOCKET_ROUTER
        )
        .then(|| crate::internal::RoutedHandle::new(handle));

        let completion_owner = if supports_completion(typ) {
            Some(crate::internal::CompletionOwner::new(handle))
        } else {
            None
        };
        let reply_owner = matches!(typ, ffi::zlink_socket_type_t::ZLINK_SOCKET_ROUTER)
            .then(|| std::sync::Arc::new(crate::internal::RouterOwnerTag));
        Ok(Self {
            handle,
            completion_owner,
            routed_handle,
            reply_owner,
        })
    }

    // -- Connection --------------------------------------------------------

    pub(crate) fn bind(&self, addr: &str) -> Result<(), BindError> {
        let c = endpoint_cstring(addr).ok_or_else(|| {
            BindError::new(
                crate::contracts::errors::errors::BindResult::InvalidArgument,
                libc::EINVAL,
            )
        })?;
        check_bind_rc(unsafe { ffi::zlink_bind(self.handle, c.as_ptr()) })
    }

    pub(crate) fn connect(&self, addr: &str) -> Result<(), ConnectError> {
        let c = endpoint_cstring(addr).ok_or_else(|| {
            ConnectError::new(
                crate::contracts::errors::errors::ConnectResult::InvalidArgument,
                libc::EINVAL,
            )
        })?;
        check_connect_rc(unsafe { ffi::zlink_connect(self.handle, c.as_ptr()) })
    }

    pub(crate) fn unbind(&self, addr: &str) -> Result<(), ConnectError> {
        let c = endpoint_cstring(addr).ok_or_else(|| {
            ConnectError::new(
                crate::contracts::errors::errors::ConnectResult::InvalidArgument,
                libc::EINVAL,
            )
        })?;
        check_connect_rc(unsafe { ffi::zlink_unbind(self.handle, c.as_ptr()) })
    }

    pub(crate) fn disconnect(&self, addr: &str) -> Result<(), ConnectError> {
        let c = endpoint_cstring(addr).ok_or_else(|| {
            ConnectError::new(
                crate::contracts::errors::errors::ConnectResult::InvalidArgument,
                libc::EINVAL,
            )
        })?;
        check_connect_rc(unsafe { ffi::zlink_disconnect(self.handle, c.as_ptr()) })
    }

    pub(crate) fn disconnect_rid(&self, peer_rid: &RoutingId) -> Result<(), ConnectError> {
        check_connect_rc(unsafe { ffi::zlink_disconnect_rid(self.handle, peer_rid.as_raw()) })
    }

    // -- Recv (direct) -----------------------------------------------------

    /// Receives a message into the [`Received`] object supplied by the caller.
    /// Passing the same [`Received`] repeatedly lets the binding refill its
    /// internal state in place after each successful call.
    ///
    /// Returns `Ok(true)` on success, `Ok(false)` when [`RecvFlags::DONT_WAIT`]
    /// finds no data, and `Err(_)` on hard error. See
    /// `doc/spec/bindings/README.md` for the caller-provided receive shape.
    pub(crate) fn recv(&self, out: &mut Received, flags: RecvFlags) -> Result<bool, RecvError> {
        let (parts, native_parts) = out.receive_scratch();
        let routing_id = recv_basic_parts(self.handle, flags.bits(), parts, native_parts)?;
        match routing_id {
            Some(routing_id) => {
                out.replace_received_parts(routing_id);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    pub(crate) fn recv_dealer(
        &self,
        out: &mut Received,
        flags: RecvFlags,
    ) -> Result<bool, RecvError> {
        let (parts, native_parts) = out.receive_scratch();
        let routing_id = recv_basic_parts(self.handle, flags.bits(), parts, native_parts)?;
        match routing_id {
            Some(routing_id) => {
                out.replace_received_parts(routing_id);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    // -- Subscribe (blocking recv) -----------------------------------------

    pub(crate) fn subscribe_recv(
        &self,
        out: &mut TopicMessage,
        flags: RecvFlags,
    ) -> Result<bool, RecvError> {
        let (parts, native_parts) = out.receive_scratch();
        let received = recv_subscribed_parts(self.handle, flags.bits(), parts, native_parts)?;
        match received {
            Some((routing_id, topic)) => {
                out.replace_received_parts(routing_id, topic);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    // -- Subscription management -------------------------------------------

    pub(crate) fn set_subscription(&self, filter: &str) -> Result<(), ConfigError> {
        let c = CString::new(filter).map_err(|_| config_validation_error())?;
        check_config_rc(unsafe { ffi::zlink_set_subscription(self.handle, c.as_ptr()) })
    }

    pub(crate) fn unset_subscription(&self, filter: &str) -> Result<(), ConfigError> {
        let c = CString::new(filter).map_err(|_| config_validation_error())?;
        check_config_rc(unsafe { ffi::zlink_unset_subscription(self.handle, c.as_ptr()) })
    }

    pub(crate) fn subscription_at(
        &self,
        index: usize,
    ) -> Result<Option<(String, bool)>, ConfigError> {
        let mut buffer = vec![0u8; DEFAULT_OPTION_BUFFER_SIZE];
        let mut len = buffer.len();
        let mut is_pattern = 0;
        let mut query = |buffer: &mut [u8], len: &mut usize| unsafe {
            ffi::zlink_subscription_at(
                self.handle,
                index,
                buffer.as_mut_ptr().cast(),
                len,
                &mut is_pattern,
            )
        };
        let mut rc = query(&mut buffer, &mut len);
        if rc == ffi::zlink_config_result_t::ZLINK_CONFIG_BUFFER_TOO_SMALL as i32 {
            buffer.resize(len, 0);
            rc = query(&mut buffer, &mut len);
        }
        if rc == ffi::zlink_config_result_t::ZLINK_CONFIG_NOT_FOUND as i32 {
            return Ok(None);
        }
        check_config_rc(rc)?;
        buffer.truncate(len);
        let filter = String::from_utf8(buffer).map_err(|_| config_validation_error())?;
        Ok(Some((filter, is_pattern != 0)))
    }

    // -- Subscription event (XPUB) -----------------------------------------

    pub(crate) fn receive_subscription_event(
        &self,
        out: &mut SubscriptionEvent,
        flags: RecvFlags,
    ) -> Result<bool, RecvError> {
        let mut subscribed: i32 = 0;
        let mut topic_buf = TopicBuffer::new();
        let mut source_rid_ptr = ptr::null();

        let (rc, topic_len) = recv_topic_with_growth(
            &mut topic_buf,
            |topic_ptr, topic_capacity, topic_len| unsafe {
                ffi::zlink_xpub_recv(
                    self.handle,
                    &mut source_rid_ptr,
                    &mut subscribed,
                    topic_ptr,
                    topic_capacity,
                    topic_len,
                    flags.bits(),
                )
            },
        );
        if rc == RecvResult::NoData as i32 {
            return Ok(false);
        }
        if rc == ffi::ZLINK_RECV_BUFFER_TOO_SMALL {
            return Err(RecvError::new(RecvResult::InternalError, libc::EPROTO));
        }
        check_recv_rc(rc)?;

        let topic = cstr_buf_to_smolstr(topic_buf.as_slice(), topic_len);
        out.replace_from(SubscriptionEvent::new(
            routing_id_from_ptr(source_rid_ptr),
            subscribed != 0,
            topic,
        ));
        Ok(true)
    }

    // -- Common typed options (per Option Policy) --------------------------

    pub(crate) fn set_send_high_water_mark(&self, value: u64) -> Result<(), ConfigError> {
        set_u64_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_SNDHWM, value)
    }

    pub(crate) fn send_high_water_mark(&self) -> Result<u64, ConfigError> {
        get_u64_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_SNDHWM)
    }

    pub(crate) fn set_receive_high_water_mark(&self, value: u64) -> Result<(), ConfigError> {
        set_u64_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_RCVHWM, value)
    }

    pub(crate) fn receive_high_water_mark(&self) -> Result<u64, ConfigError> {
        get_u64_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_RCVHWM)
    }

    pub(crate) fn set_linger(&self, duration: Option<Duration>) -> Result<(), ConfigError> {
        set_optional_duration_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_LINGER, duration)
    }

    pub(crate) fn linger(&self) -> Result<Option<Duration>, ConfigError> {
        get_optional_duration_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_LINGER)
    }

    pub(crate) fn set_send_timeout(&self, duration: Option<Duration>) -> Result<(), ConfigError> {
        set_optional_duration_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_SNDTIMEO,
            duration,
        )
    }

    pub(crate) fn send_timeout(&self) -> Result<Option<Duration>, ConfigError> {
        get_optional_duration_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_SNDTIMEO)
    }

    pub(crate) fn set_receive_timeout(
        &self,
        duration: Option<Duration>,
    ) -> Result<(), ConfigError> {
        set_optional_duration_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_RCVTIMEO,
            duration,
        )
    }

    pub(crate) fn receive_timeout(&self) -> Result<Option<Duration>, ConfigError> {
        get_optional_duration_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_RCVTIMEO)
    }

    pub(crate) fn set_reconnect_interval(&self, d: Duration) -> Result<(), ConfigError> {
        set_duration_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_RECONNECT_IVL, d)
    }

    pub(crate) fn reconnect_interval(&self) -> Result<Duration, ConfigError> {
        get_duration_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_RECONNECT_IVL)
    }

    pub(crate) fn set_reconnect_interval_max(&self, d: Duration) -> Result<(), ConfigError> {
        set_duration_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_RECONNECT_IVL_MAX,
            d,
        )
    }

    pub(crate) fn reconnect_interval_max(&self) -> Result<Duration, ConfigError> {
        get_duration_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_RECONNECT_IVL_MAX,
        )
    }

    pub(crate) fn set_submit_retry_mode(&self, value: i32) -> Result<(), ConfigError> {
        set_int_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_SUBMIT_RETRY_MODE,
            value,
        )
    }

    pub(crate) fn submit_retry_mode(&self) -> Result<i32, ConfigError> {
        get_int_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_SUBMIT_RETRY_MODE,
        )
    }

    pub(crate) fn set_submit_retry_timeout(&self, d: Duration) -> Result<(), ConfigError> {
        set_duration_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_SUBMIT_RETRY_TIMEOUT,
            d,
        )
    }

    pub(crate) fn submit_retry_timeout(&self) -> Result<Duration, ConfigError> {
        get_duration_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_SUBMIT_RETRY_TIMEOUT,
        )
    }

    pub(crate) fn set_submit_retry_attempts(&self, value: i32) -> Result<(), ConfigError> {
        set_int_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_SUBMIT_RETRY_ATTEMPTS,
            value,
        )
    }

    pub(crate) fn submit_retry_attempts(&self) -> Result<i32, ConfigError> {
        get_int_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_SUBMIT_RETRY_ATTEMPTS,
        )
    }

    pub(crate) fn set_max_message_size(&self, bytes: i64) -> Result<(), ConfigError> {
        let v = bytes;
        check_config_rc(unsafe {
            ffi::zlink_set_option(
                self.handle,
                ffi::zlink_option_t::ZLINK_OPT_MAXMSGSIZE,
                &v as *const i64 as *const c_void,
                std::mem::size_of::<i64>(),
            )
        })
    }

    pub(crate) fn max_message_size(&self) -> Result<i64, ConfigError> {
        get_i64_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_MAXMSGSIZE)
    }

    pub(crate) fn set_backlog(&self, value: i32) -> Result<(), ConfigError> {
        set_int_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_BACKLOG, value)
    }

    pub(crate) fn backlog(&self) -> Result<i32, ConfigError> {
        get_int_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_BACKLOG)
    }

    pub(crate) fn set_tcp_keepalive(&self, enabled: bool) -> Result<(), ConfigError> {
        set_bool_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_TCP_KEEPALIVE,
            enabled,
        )
    }

    pub(crate) fn tcp_keepalive(&self) -> Result<bool, ConfigError> {
        get_bool_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_TCP_KEEPALIVE)
    }

    pub(crate) fn set_tcp_no_delay(&self, enabled: bool) -> Result<(), ConfigError> {
        set_bool_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_TCP_NODELAY,
            enabled,
        )
    }

    pub(crate) fn tcp_no_delay(&self) -> Result<bool, ConfigError> {
        get_bool_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_TCP_NODELAY)
    }

    pub(crate) fn set_ipv6(&self, enabled: bool) -> Result<(), ConfigError> {
        set_bool_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_IPV6, enabled)
    }

    pub(crate) fn ipv6(&self) -> Result<bool, ConfigError> {
        get_bool_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_IPV6)
    }

    pub(crate) fn set_immediate(&self, enabled: bool) -> Result<(), ConfigError> {
        set_bool_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_IMMEDIATE,
            enabled,
        )
    }

    pub(crate) fn immediate(&self) -> Result<bool, ConfigError> {
        get_bool_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_IMMEDIATE)
    }

    pub(crate) fn set_connect_timeout(&self, d: Duration) -> Result<(), ConfigError> {
        set_duration_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_CONNECT_TIMEOUT,
            d,
        )
    }

    pub(crate) fn connect_timeout(&self) -> Result<Duration, ConfigError> {
        get_duration_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_CONNECT_TIMEOUT)
    }

    pub(crate) fn set_rid_duplicate_policy(&self, value: i32) -> Result<(), ConfigError> {
        set_int_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_RID_DUPLICATE_POLICY,
            value,
        )
    }

    pub(crate) fn rid_duplicate_policy(&self) -> Result<i32, ConfigError> {
        get_int_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_RID_DUPLICATE_POLICY,
        )
    }

    pub(crate) fn set_routing_id(&self, id: &RoutingId) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_set_routing_id(self.handle, id.data().as_ptr() as *const c_void, id.len())
        })
    }

    pub(crate) fn routing_id(&self) -> Result<RoutingId, ConfigError> {
        let mut raw = MaybeUninit::<ffi::zlink_routing_id_t>::uninit();
        check_config_rc(unsafe { ffi::zlink_get_routing_id(self.handle, raw.as_mut_ptr()) })?;
        Ok(RoutingId::from_raw(unsafe { raw.assume_init() }))
    }

    /// Sets this DEALER/ROUTER socket's local receive-flow state. Control uses
    /// the Application connection for count-1 peers and the Completion
    /// connection for count-2 ROUTER-ROUTER peers. `value` is the C ABI discriminant
    /// (0 = RUNNING, 1 = PAUSED; see `ReceiveFlowState`). Repeating the
    /// current state succeeds as a no-op. Core reports
    /// `ZLINK_CONFIG_NOT_SUPPORTED` for any socket type other than
    /// DEALER/ROUTER.
    pub(crate) fn set_receive_flow_state(&self, value: i32) -> Result<(), ConfigError> {
        check_config_rc(unsafe { ffi::zlink_socket_set_receive_flow_state(self.handle, value) })
    }

    pub(crate) fn last_endpoint(&self) -> Result<String, ConfigError> {
        let mut buf = [0u8; DEFAULT_OPTION_BUFFER_SIZE];
        let mut len = buf.len();
        check_config_rc(unsafe {
            ffi::zlink_get_option(
                self.handle,
                ffi::zlink_option_t::ZLINK_OPT_LAST_ENDPOINT,
                buf.as_mut_ptr() as *mut c_void,
                &mut len,
            )
        })?;
        let s = unsafe { CStr::from_ptr(buf.as_ptr() as *const i8) };
        Ok(s.to_string_lossy().into_owned())
    }

    pub(crate) fn set_tls_server(
        &self,
        cert: &str,
        key: &str,
        require_client_cert: bool,
    ) -> Result<(), ConfigError> {
        let c_cert = CString::new(cert).map_err(|_| config_validation_error())?;
        let c_key = CString::new(key).map_err(|_| config_validation_error())?;
        match check_config_rc(unsafe {
            ffi::zlink_set_tls_server(
                self.handle,
                c_cert.as_ptr(),
                c_key.as_ptr(),
                if require_client_cert { 1 } else { 0 },
            )
        }) {
            Ok(()) => Ok(()),
            Err(err)
                if err.code() == crate::contracts::errors::errors::ConfigResult::InvalidHandle =>
            {
                self.set_tls_cert(cert)?;
                self.set_tls_key(key)?;
                set_bool_opt(
                    self.handle,
                    ffi::zlink_option_t::ZLINK_OPT_TLS_REQUIRE_CLIENT_CERT,
                    require_client_cert,
                )
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) fn set_tls_cert(&self, cert: &str) -> Result<(), ConfigError> {
        set_string_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_TLS_CERT, cert)
    }

    pub(crate) fn set_tls_key(&self, key: &str) -> Result<(), ConfigError> {
        set_string_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_TLS_KEY, key)
    }

    pub(crate) fn set_tls_ca(&self, ca_cert: &str) -> Result<(), ConfigError> {
        set_string_opt(self.handle, ffi::zlink_option_t::ZLINK_OPT_TLS_CA, ca_cert)
    }

    pub(crate) fn set_tls_hostname(&self, hostname: &str) -> Result<(), ConfigError> {
        set_string_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_TLS_HOSTNAME,
            hostname,
        )
    }

    pub(crate) fn set_tls_trust_system(&self, trust_system: bool) -> Result<(), ConfigError> {
        set_bool_opt(
            self.handle,
            ffi::zlink_option_t::ZLINK_OPT_TLS_TRUST_SYSTEM,
            trust_system,
        )
    }

    pub(crate) fn set_tls_client(
        &self,
        ca_cert: &str,
        hostname: &str,
        trust_system: bool,
    ) -> Result<(), ConfigError> {
        let c_ca = CString::new(ca_cert).map_err(|_| config_validation_error())?;
        let c_host = CString::new(hostname).map_err(|_| config_validation_error())?;
        match check_config_rc(unsafe {
            ffi::zlink_set_tls_client(
                self.handle,
                c_ca.as_ptr(),
                c_host.as_ptr(),
                if trust_system { 1 } else { 0 },
            )
        }) {
            Ok(()) => Ok(()),
            Err(err)
                if err.code() == crate::contracts::errors::errors::ConfigResult::InvalidHandle =>
            {
                self.set_tls_ca(ca_cert)?;
                self.set_tls_hostname(hostname)?;
                self.set_tls_trust_system(trust_system)
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) fn close(&mut self) -> Result<(), CloseError> {
        if self.handle.is_null() {
            return Ok(());
        }
        let close_native = || {
            if let Some(routed) = &self.routed_handle {
                routed.close_native()
            } else {
                unsafe { ffi::zlink_close(self.handle) }
            }
        };
        let close_rc = if let Some(owner) = &self.completion_owner {
            owner.close_with(close_native)
        } else {
            close_native()
        };
        check_close_rc(close_rc)?;
        if let Some(routed) = &self.routed_handle {
            routed.detach();
        }
        self.handle = ptr::null_mut();
        Ok(())
    }

    // -- PUB-option helpers ------------------------------------------------
    //
    // These were previously duplicated as free functions in pub_socket.rs and
    // xpub.rs plus pub(crate) methods on both PubSocket and XPubSocket. Hosting
    // them on SocketInner lets PubSocketOptions hold a `&SocketInner` directly
    // and call them without the trait + impl trampoline chain.

    pub(crate) fn set_pub_bool_opt(
        &self,
        opt: ffi::zlink_pub_option_t,
        value: bool,
    ) -> Result<(), ConfigError> {
        let v: i32 = if value { 1 } else { 0 };
        check_config_rc(unsafe {
            ffi::zlink_set_pub_option(
                self.handle,
                opt,
                &v as *const i32 as *const c_void,
                std::mem::size_of::<i32>(),
            )
        })
    }

    pub(crate) fn get_pub_int_opt(&self, opt: ffi::zlink_pub_option_t) -> Result<i32, ConfigError> {
        let mut value: i32 = 0;
        let mut len = std::mem::size_of::<i32>();
        check_config_rc(unsafe {
            ffi::zlink_get_pub_option(
                self.handle,
                opt,
                &mut value as *mut i32 as *mut c_void,
                &mut len,
            )
        })?;
        Ok(value)
    }

    pub(crate) fn get_pub_bool_opt(
        &self,
        opt: ffi::zlink_pub_option_t,
    ) -> Result<bool, ConfigError> {
        Ok(self.get_pub_int_opt(opt)? != 0)
    }

    pub(crate) fn set_pub_bytes_opt(
        &self,
        opt: ffi::zlink_pub_option_t,
        value: &[u8],
    ) -> Result<(), ConfigError> {
        let ptr = if value.is_empty() {
            std::ptr::null()
        } else {
            value.as_ptr() as *const c_void
        };
        check_config_rc(unsafe { ffi::zlink_set_pub_option(self.handle, opt, ptr, value.len()) })
    }

    pub(crate) fn get_pub_message_opt(
        &self,
        opt: ffi::zlink_pub_option_t,
    ) -> Result<crate::contracts::messaging::message::Message, ConfigError> {
        // Welcome messages normally fit in the default option buffer. Core
        // reports the required length on a small buffer (as
        // BUFFER_TOO_SMALL, or INVALID_ARGUMENT on older Core builds). Retry
        // once only when the reported length exceeds this buffer, bounded to
        // 64 KiB.
        const MAX_MESSAGE_OPTION_SIZE: usize = 64 * 1024;
        let mut buf = vec![0u8; DEFAULT_OPTION_BUFFER_SIZE];
        let mut filled = buf.len();
        let mut rc = unsafe {
            ffi::zlink_get_pub_option(
                self.handle,
                opt,
                buf.as_mut_ptr() as *mut c_void,
                &mut filled,
            )
        };
        let required_length_reported = filled > buf.len();
        if rc == ffi::zlink_config_result_t::ZLINK_CONFIG_BUFFER_TOO_SMALL as i32
            || (rc == ffi::zlink_config_result_t::ZLINK_CONFIG_INVALID_ARGUMENT as i32
                && required_length_reported)
        {
            if filled > MAX_MESSAGE_OPTION_SIZE {
                return Err(check_config_rc(rc).unwrap_err());
            }
            buf.resize(filled, 0);
            let mut retry_len = buf.len();
            rc = unsafe {
                ffi::zlink_get_pub_option(
                    self.handle,
                    opt,
                    buf.as_mut_ptr() as *mut c_void,
                    &mut retry_len,
                )
            };
            check_config_rc(rc)?;
            filled = retry_len;
        } else {
            check_config_rc(rc)?;
        }
        buf.truncate(filled);
        crate::contracts::messaging::message::Message::try_from(&buf[..filled])
    }

    // -- SUB-option helper -------------------------------------------------

    pub(crate) fn get_sub_int_opt(&self, opt: ffi::zlink_sub_option_t) -> Result<i32, ConfigError> {
        let mut value: i32 = 0;
        let mut len = std::mem::size_of::<i32>();
        check_config_rc(unsafe {
            ffi::zlink_get_sub_option(
                self.handle,
                opt,
                &mut value as *mut i32 as *mut c_void,
                &mut len,
            )
        })?;
        Ok(value)
    }

    // -- ROUTER-option helpers --------------------------------------------
    //
    // Same shape as the PUB/SUB helpers above: RouterSocketOptions holds a
    // `&SocketInner` and dispatches here directly, eliminating the previous
    // wrapper -> trait -> per-type forward indirection.

    pub(crate) fn set_router_bool_opt(
        &self,
        opt: ffi::zlink_router_option_t,
        value: bool,
    ) -> Result<(), ConfigError> {
        let v: i32 = if value { 1 } else { 0 };
        check_config_rc(unsafe {
            ffi::zlink_set_router_option(
                self.handle,
                opt,
                &v as *const i32 as *const c_void,
                std::mem::size_of::<i32>(),
            )
        })
    }

    pub(crate) fn set_router_i32_opt(
        &self,
        opt: ffi::zlink_router_option_t,
        value: i32,
    ) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_set_router_option(
                self.handle,
                opt,
                &value as *const i32 as *const c_void,
                std::mem::size_of::<i32>(),
            )
        })
    }

    pub(crate) fn set_router_u32_opt(
        &self,
        opt: ffi::zlink_router_option_t,
        value: u32,
    ) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_set_router_option(
                self.handle,
                opt,
                &value as *const u32 as *const c_void,
                std::mem::size_of::<u32>(),
            )
        })
    }

    pub(crate) fn set_router_bytes_opt(
        &self,
        opt: ffi::zlink_router_option_t,
        value: &[u8],
    ) -> Result<(), ConfigError> {
        let ptr = if value.is_empty() {
            std::ptr::null()
        } else {
            value.as_ptr() as *const c_void
        };
        check_config_rc(unsafe { ffi::zlink_set_router_option(self.handle, opt, ptr, value.len()) })
    }

    pub(crate) fn get_router_i32_opt(
        &self,
        opt: ffi::zlink_router_option_t,
    ) -> Result<i32, ConfigError> {
        let mut value: i32 = 0;
        let mut len = std::mem::size_of::<i32>();
        check_config_rc(unsafe {
            ffi::zlink_get_router_option(
                self.handle,
                opt,
                &mut value as *mut i32 as *mut c_void,
                &mut len,
            )
        })?;
        Ok(value)
    }

    pub(crate) fn get_router_u32_opt(
        &self,
        opt: ffi::zlink_router_option_t,
    ) -> Result<u32, ConfigError> {
        let mut value: u32 = 0;
        let mut len = std::mem::size_of::<u32>();
        check_config_rc(unsafe {
            ffi::zlink_get_router_option(
                self.handle,
                opt,
                &mut value as *mut u32 as *mut c_void,
                &mut len,
            )
        })?;
        Ok(value)
    }

    // -- DEALER-option helpers --------------------------------------------

    pub(crate) fn get_dealer_u32_opt(
        &self,
        opt: ffi::zlink_dealer_option_t,
    ) -> Result<u32, ConfigError> {
        let mut value: u32 = 0;
        let mut len = std::mem::size_of::<u32>();
        check_config_rc(unsafe {
            ffi::zlink_get_dealer_option(
                self.handle,
                opt,
                &mut value as *mut u32 as *mut c_void,
                &mut len,
            )
        })?;
        Ok(value)
    }

    pub(crate) fn get_dealer_i32_opt(
        &self,
        opt: ffi::zlink_dealer_option_t,
    ) -> Result<i32, ConfigError> {
        let mut value: i32 = 0;
        let mut len = std::mem::size_of::<i32>();
        check_config_rc(unsafe {
            ffi::zlink_get_dealer_option(
                self.handle,
                opt,
                &mut value as *mut i32 as *mut c_void,
                &mut len,
            )
        })?;
        Ok(value)
    }

    pub(crate) fn set_dealer_bool_opt(
        &self,
        opt: ffi::zlink_dealer_option_t,
        value: bool,
    ) -> Result<(), ConfigError> {
        let v: i32 = if value { 1 } else { 0 };
        check_config_rc(unsafe {
            ffi::zlink_set_dealer_option(
                self.handle,
                opt,
                &v as *const i32 as *const c_void,
                std::mem::size_of::<i32>(),
            )
        })
    }

    pub(crate) fn set_dealer_u32_opt(
        &self,
        opt: ffi::zlink_dealer_option_t,
        value: u32,
    ) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_set_dealer_option(
                self.handle,
                opt,
                &value as *const u32 as *const c_void,
                std::mem::size_of::<u32>(),
            )
        })
    }

    pub(crate) fn set_dealer_i32_opt(
        &self,
        opt: ffi::zlink_dealer_option_t,
        value: i32,
    ) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_set_dealer_option(
                self.handle,
                opt,
                &value as *const i32 as *const c_void,
                std::mem::size_of::<i32>(),
            )
        })
    }

    // -- STREAM-option helpers --------------------------------------------

    pub(crate) fn set_stream_bool_opt(
        &self,
        opt: ffi::zlink_stream_option_t,
        value: bool,
    ) -> Result<(), ConfigError> {
        let v: i32 = if value { 1 } else { 0 };
        check_config_rc(unsafe {
            ffi::zlink_set_stream_option(
                self.handle,
                opt,
                &v as *const i32 as *const c_void,
                std::mem::size_of::<i32>(),
            )
        })
    }

    pub(crate) fn get_stream_bool_opt(
        &self,
        opt: ffi::zlink_stream_option_t,
    ) -> Result<bool, ConfigError> {
        let mut value: i32 = 0;
        let mut len = std::mem::size_of::<i32>();
        check_config_rc(unsafe {
            ffi::zlink_get_stream_option(
                self.handle,
                opt,
                &mut value as *mut i32 as *mut c_void,
                &mut len,
            )
        })?;
        Ok(value != 0)
    }

    pub(crate) fn set_stream_recv_mode(&self, value: i32) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_set_stream_option(
                self.handle,
                ffi::zlink_stream_option_t::ZLINK_STREAM_OPT_RECV_MODE,
                &value as *const i32 as *const c_void,
                std::mem::size_of::<i32>(),
            )
        })
    }

    pub(crate) fn stream_recv_mode(&self) -> Result<i32, ConfigError> {
        let mut value = 0i32;
        let mut len = std::mem::size_of::<i32>();
        check_config_rc(unsafe {
            ffi::zlink_get_stream_option(
                self.handle,
                ffi::zlink_stream_option_t::ZLINK_STREAM_OPT_RECV_MODE,
                &mut value as *mut i32 as *mut c_void,
                &mut len,
            )
        })?;
        Ok(value)
    }
}

impl Drop for crate::internal::SocketStorage {
    fn drop(&mut self) {
        if self.handle.is_null() {
            return;
        }
        let close_native = || {
            if let Some(routed) = &self.routed_handle {
                routed.close_native()
            } else {
                unsafe { ffi::zlink_close(self.handle) }
            }
        };
        // Core close is fail-fast; a drop cannot report or retry its result.
        // The Rust object is gone either way, so its waiters end here.
        if let Some(owner) = &self.completion_owner {
            owner.close_with(close_native);
            owner.shutdown();
        } else {
            close_native();
        }
        if let Some(routed) = &self.routed_handle {
            routed.detach();
        }
    }
}

fn supports_completion(typ: ffi::zlink_socket_type_t) -> bool {
    matches!(
        typ,
        ffi::zlink_socket_type_t::ZLINK_SOCKET_PAIR
            | ffi::zlink_socket_type_t::ZLINK_SOCKET_DEALER
            | ffi::zlink_socket_type_t::ZLINK_SOCKET_ROUTER
            | ffi::zlink_socket_type_t::ZLINK_SOCKET_STREAM
    )
}

impl crate::internal::RoutedHandle {
    pub(crate) fn close_native(&self) -> i32 {
        let handle = self.handle();
        if handle.is_null() {
            return 0;
        }
        let rc = unsafe { crate::runtime::native::ffi::zlink_close(handle) };
        if rc == 0 {
            self.detach();
        }
        rc
    }
}
