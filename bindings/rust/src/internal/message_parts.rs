use crate::contracts::messaging::message::Message;
use crate::native::ffi::zlink_msg_t;

/// Inline part count. A three-value enum (not `u8`) so the outer enum can store its tag in this byte's
/// unused values; `MessageParts` stays 136B instead of 160B.
#[derive(Clone, Copy)]
#[repr(u8)]
pub(crate) enum InlineLen {
    Zero = 0,
    One = 1,
    Two = 2,
}

pub(crate) enum MessageParts {
    Inline {
        parts: [zlink_msg_t; 2],
        len: InlineLen,
    },
    Heap(Vec<zlink_msg_t>),
}

impl Default for MessageParts {
    fn default() -> Self {
        Self::Inline {
            parts: [zlink_msg_t::recv_slot(), zlink_msg_t::recv_slot()],
            len: InlineLen::Zero,
        }
    }
}

impl MessageParts {
    #[inline]
    pub(crate) fn push(&mut self, message: Message) {
        let heap = match self {
            Self::Heap(parts) => {
                parts.push(message.into_raw());
                return;
            }
            Self::Inline { parts, len } => match *len {
                InlineLen::Zero => {
                    parts[0] = message.into_raw();
                    *len = InlineLen::One;
                    return;
                }
                InlineLen::One => {
                    parts[1] = message.into_raw();
                    *len = InlineLen::Two;
                    return;
                }
                InlineLen::Two => {
                    let mut heap = Vec::with_capacity(parts.len() + 1);
                    heap.extend_from_slice(parts);
                    heap.push(message.into_raw());
                    // The parts now belong to `heap`; empty the inline value so its Drop closes nothing.
                    *len = InlineLen::Zero;
                    heap
                }
            },
        };
        *self = Self::Heap(heap);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => *len as usize,
            Self::Heap(parts) => parts.len(),
        }
    }

    pub(crate) fn iter_mut(&mut self) -> std::slice::IterMut<'_, zlink_msg_t> {
        self.as_mut_slice().iter_mut()
    }

    pub(crate) fn as_mut_ptr(&mut self) -> *mut zlink_msg_t {
        self.as_mut_slice().as_mut_ptr()
    }

    pub(crate) fn clear(&mut self) {
        match self {
            Self::Inline { len, .. } => *len = InlineLen::Zero,
            Self::Heap(parts) => parts.clear(),
        }
    }

    fn as_mut_slice(&mut self) -> &mut [zlink_msg_t] {
        match self {
            Self::Inline { parts, len } => &mut parts[..*len as usize],
            Self::Heap(parts) => parts.as_mut_slice(),
        }
    }
}

const _: () = assert!(std::mem::size_of::<MessageParts>() == 136);
