use crate::contracts::core::routing_id::RoutingId;
use crate::runtime::native::ffi;

impl RoutingId {
    pub(crate) fn as_raw(&self) -> &ffi::zlink_routing_id_t {
        unsafe { &*(self as *const Self).cast::<ffi::zlink_routing_id_t>() }
    }

    pub(crate) fn from_raw(raw: ffi::zlink_routing_id_t) -> Self {
        Self {
            size: raw.size,
            data: raw.data,
        }
    }

    pub(crate) fn from_raw_optional(raw: ffi::zlink_routing_id_t) -> Option<Self> {
        if raw.size == 0 {
            None
        } else {
            Some(Self::from_raw(raw))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn received_ids_compare_and_hash_by_their_valid_bytes() {
        // Core fills only `size` bytes, so a received id can carry older bytes after them.
        let mut raw = ffi::zlink_routing_id_t {
            size: 4,
            data: [0xA5; 255],
        };
        raw.data[..4].copy_from_slice(b"peer");
        let received = RoutingId::from_raw(raw);
        let created = RoutingId::from(b"peer");

        assert_eq!(received, created);
        assert!(HashSet::from([created]).contains(&received));
        assert_ne!(received, RoutingId::from(b"pee"));
        assert_ne!(received, RoutingId::from(b"peex"));
    }
}
