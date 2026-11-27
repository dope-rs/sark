use dope_quic::{
    conn::stream::resident::Tag,
    wire::{Mark, stream::Id, varint::VarInt},
};
use o3::{buffer::hold, depot::capacity};
use output::WritePayload;
use sark_core::manifold::stream::Boundary;

use crate::{conn::output, stream};

pub enum Content<'d> {
    Wire {
        prefix: output::WritePrefix,
        payload: Option<Vec<u8>>,
    },
    Data {
        length: VarInt,
        payload: WritePayload<'d>,
    },
}

pub struct Write<'d> {
    stream_id: Id,
    pub content: Content<'d>,
    state: Tag,
}

impl Content<'_> {
    pub(in crate::conn) fn charge(&self) -> output::WriteCharge {
        match self {
            Self::Wire { prefix, payload } => {
                let prefix = prefix.charge();
                let (wire, resident) = match payload {
                    Some(bytes) => (bytes.len(), bytes.capacity()),
                    None => (0, 0),
                };
                output::WriteCharge::new(prefix.wire_bytes + wire, prefix.resident_bytes + resident)
            }
            Self::Data { length, payload } => output::WriteCharge::new(
                1 + usize::from(length.encoded_len()) + length.get() as usize,
                payload.resident_len(),
            ),
        }
    }

    pub(in crate::conn) fn retained(&self) -> hold::Charge {
        match self {
            Self::Data { payload, .. } => payload.retention(),
            Self::Wire { prefix, payload } => {
                let prefix = prefix.retention();
                let body = match payload {
                    Some(bytes) => hold::Charge::from_owner(bytes.len(), bytes.capacity()),
                    None => hold::Charge::default(),
                };
                hold::Charge {
                    logical_bytes: prefix.logical_bytes + body.logical_bytes,
                    resident_bytes: prefix.resident_bytes + body.resident_bytes,
                    owners: prefix.owners + body.owners,
                }
            }
        }
    }
}

impl<'d> Write<'d> {
    pub(in crate::conn::io::write) fn new(
        target: stream::Target,
        content: Content<'d>,
        boundary: Boundary,
    ) -> Self {
        let mark = match boundary {
            Boundary::More => Mark::Clear,
            Boundary::End => Mark::Set,
        };
        Self {
            stream_id: target.stream_id(),
            content,
            state: Tag::new(target.key(), mark),
        }
    }

    pub(in crate::conn::io::write) fn single(
        target: stream::Target,
        prefix: output::WritePrefix,
        boundary: Boundary,
    ) -> Self {
        Self::new(
            target,
            Content::Wire {
                prefix,
                payload: None,
            },
            boundary,
        )
    }

    pub(crate) fn target(&self) -> stream::Target {
        match self.state.key() {
            Some(key) => stream::Target::resident(self.stream_id, key),
            None => stream::Target::new(self.stream_id),
        }
    }

    pub const fn stream_id(&self) -> Id {
        self.stream_id
    }

    pub const fn boundary(&self) -> Boundary {
        match self.state.mark() {
            Mark::Clear => Boundary::More,
            Mark::Set => Boundary::End,
        }
    }

    pub(in crate::conn::io::write) fn charge(&self) -> output::WriteCharge {
        self.content.charge()
    }

    pub(in crate::conn) fn retained(&self) -> hold::Charge {
        self.content.retained()
    }

    pub(in crate::conn::io::write) fn demand(&self) -> (usize, usize, usize, capacity::Count) {
        match &self.content {
            Content::Wire { prefix, payload } => {
                let first = u32::from(!prefix.is_empty());
                let prefix = if first == 0 {
                    output::WriteCharge::default()
                } else {
                    prefix.charge()
                };
                let (wire, resident, second) = match payload {
                    Some(bytes) if !bytes.is_empty() => (bytes.len(), bytes.capacity(), 1),
                    _ => (0, 0, 0),
                };
                (
                    prefix.wire_bytes + wire,
                    prefix.resident_bytes + resident,
                    (first + second) as usize,
                    capacity::Count::new(first + second),
                )
            }
            Content::Data { length, payload } => {
                let (resident, segments, second) = if length.get() == 0 {
                    (0, 0, 0)
                } else {
                    let segments = match payload {
                        WritePayload::Owned(_) => 1,
                        WritePayload::Retained(source) => source.count().into_raw() as usize,
                    };
                    (payload.resident_len(), segments, 1)
                };
                (
                    1 + usize::from(length.encoded_len()) + length.get() as usize,
                    resident,
                    1 + segments,
                    capacity::Count::new(1 + second),
                )
            }
        }
    }
}

mod raw {
    use super::*;
    use dope_quic::stream::send;
    use o3::{
        buffer::storage::inline,
        depot::{arena::linked::slots, raw::Proof},
        mem::slot,
    };
    use std::{mem::ManuallyDrop, ptr};

    unsafe fn owned<'d>(
        bytes: &mut Vec<u8>,
        nodes: &mut ManuallyDrop<
            slots::Reserve<send::Buffer<'d>, slots::Bound<'_, send::Buffer<'d>>>,
        >,
    ) {
        // SAFETY: the original uninitialized source consumes this field once.
        // The same exact reserve contains one slot for every nonempty field.
        unsafe {
            if bytes.is_empty() {
                ptr::drop_in_place(bytes);
            } else {
                slots::Reserve::append(Proof::new(nodes), send::Buffer::Owned(ptr::read(bytes)));
            }
        }
    }

    impl<'d> Write<'d> {
        /// # Safety
        /// This original initialized Write owns the exact debited nonempty fields.
        pub(in crate::conn::io::write) unsafe fn publish(
            owner: slot::Occupied<'_, Self>,
            nodes: slots::Reserve<send::Buffer<'d>, slots::Bound<'_, send::Buffer<'d>>>,
        ) -> send::Boundary {
            let boundary = match owner.boundary() {
                Boundary::More => send::Boundary::More,
                Boundary::End => send::Boundary::End,
            };
            let mut backing = owner.into_uninit();
            let value = backing.get_mut().as_mut_ptr();
            let mut nodes = ManuallyDrop::new(nodes);
            // SAFETY: this same initialized owner consumes each field exactly once.
            // The admitted DATA length is unchanged; publication has no fallible step.
            unsafe {
                match &mut *ptr::addr_of_mut!((*value).content) {
                    Content::Wire { prefix, payload } => {
                        match prefix {
                            output::WritePrefix::Inline(bytes) => {
                                if !bytes.is_empty() {
                                    slots::Reserve::append(
                                        Proof::new(&mut nodes),
                                        send::Buffer::Inline(ptr::read(bytes)),
                                    );
                                }
                            }
                            output::WritePrefix::Owned(bytes) => owned(bytes, &mut nodes),
                        }
                        if let Some(bytes) = payload {
                            owned(bytes, &mut nodes);
                        }
                    }
                    Content::Data { length, payload } => {
                        let packed = length.pack();
                        let mut prefix = inline::Bytes::new();
                        let fill = inline::Fill::new(&mut prefix);
                        let (fill, _) = fill.write::<1, 23>(b"\0".into());
                        let (_, _) = fill.write::<8, 15>((&packed).into());
                        slots::Reserve::append(
                            Proof::new(&mut nodes),
                            send::Buffer::Inline(prefix),
                        );
                        match payload {
                            WritePayload::Owned(bytes) => owned(bytes, &mut nodes),
                            WritePayload::Retained(source) => {
                                if length.get() == 0 {
                                    ptr::drop_in_place(source);
                                } else {
                                    slots::Reserve::append(
                                        Proof::new(&mut nodes),
                                        send::Buffer::Retained(ptr::read(source)),
                                    );
                                }
                            }
                        }
                    }
                }
            }
            boundary
        }
    }
}
