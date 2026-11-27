use core::task::Poll;

use o3::{
    buffer,
    buffer::storage,
    depot::{arena::linked::slots, capacity, raw::Project as _},
};
use sark_core::manifold::{self, schedule};

use crate::{
    Reason, details, message, metadata,
    server::{
        call::credits,
        egress::{self, pending},
    },
};

enum Source<'a, const N: usize> {
    Retained(storage::Shared),
    Vector(Vec<u8>),
    Slices(Option<buffer::raw::Slices<'a, N>>),
}

impl<const N: usize> Source<'_, N> {
    fn len(&self) -> usize {
        match self {
            Self::Retained(payload) => payload.len(),
            Self::Vector(payload) => payload.len(),
            Self::Slices(source) => source
                .as_ref()
                .map_or(0, |source| source.len().get() as usize),
        }
    }

    fn try_build(self) -> Result<storage::Shared, crate::Status> {
        match self {
            Self::Retained(payload) => Ok(payload),
            Self::Vector(mut payload) => {
                Ok(storage::Shared::try_from(&mut payload)
                    .map_err(storage::AllocError::Exhausted)?)
            }
            Self::Slices(Some(source)) => Ok(source
                .try_owned()
                .map_err(storage::AllocError::Exhausted)?
                .into_shared()),
            Self::Slices(None) => Ok(storage::Shared::new()),
        }
    }
}

enum Output<'a> {
    Exhausted,
    Ready {
        staged: credits::Staged<'a>,
        slot: slots::Vacant<storage::Shared, slots::Bound<'a, storage::Shared>>,
    },
}

enum Position<'a> {
    Vacant(&'a mut Option<pending::Pending>),
    Open(&'a mut pending::Pending),
    Complete(&'a mut pending::Pending),
}

pub struct Response<'a> {
    metadata: metadata::Metadata,
    trailers: metadata::Metadata,
    status: Result<Option<crate::Status>, crate::Status>,
    position: Position<'a>,
    output: Output<'a>,
    message_limit: capacity::Count,
    wire_limit: usize,
    ready: bool,
}

#[repr(u8)]
pub enum Lifecycle {
    Keep,
    Open,
}

enum PushError {
    Full,
    Credit(details::Credit),
    Status(crate::Status),
}

struct Encode<'a, 'store>(&'a mut Response<'store>);

impl<'a> Response<'a> {
    /// # Safety
    /// Key is live or reserved in this connection's unchanged output row extent.
    pub(in crate::server) unsafe fn new<'s, const COMPLETE: bool, K: manifold::raw::Key>(
        mut place: o3::mem::slot::Vacant<'s, Self>,
        store: &'a mut egress::Store,
        key: K,
    ) -> o3::mem::slot::Occupied<'s, Self>
    where
        'a: 's,
    {
        // SAFETY: the caller retains this store's admitted row index.
        let lane = unsafe { (&mut store.lanes).project(key.slot()) };
        let ready = !lane.is_empty();
        let (slot, state) = lane.reserve();
        let position = match &mut state.pending {
            Some(pending) => {
                if pending.trailer.is_some() {
                    Position::Complete(pending)
                } else {
                    Position::Open(pending)
                }
            }
            vacant @ None => Position::Vacant(vacant),
        };
        let output = match slot {
            None => Output::Exhausted,
            Some(slot) => Output::Ready {
                slot,
                staged: credits::Staged::new(&mut store.credits, &mut state.charge),
            },
        };
        let target = place.get_mut().as_mut_ptr();
        // SAFETY: the original vacancy owns this aligned Self destination.
        unsafe {
            std::ptr::addr_of_mut!((*target).metadata).write(metadata::Metadata::new());
            std::ptr::addr_of_mut!((*target).trailers).write(metadata::Metadata::new());
            std::ptr::addr_of_mut!((*target).status).write(Ok(if COMPLETE {
                Some(crate::Status::ok())
            } else {
                None
            }));
            std::ptr::addr_of_mut!((*target).position).write(position);
            std::ptr::addr_of_mut!((*target).output).write(output);
            std::ptr::addr_of_mut!((*target).message_limit).write(store.message_limit);
            std::ptr::addr_of_mut!((*target).wire_limit).write(store.wire_limit);
            std::ptr::addr_of_mut!((*target).ready).write(ready);
            place.assume_init()
        }
    }

    fn invalid(reason: Reason) -> crate::Status {
        crate::Status::new(crate::Code::Internal, reason)
    }

    pub fn metadata_mut(&mut self) -> &mut metadata::Metadata {
        &mut self.metadata
    }

    pub fn trailers_mut(&mut self) -> &mut metadata::Metadata {
        &mut self.trailers
    }

    pub fn finish_with(&mut self, status: crate::Status) {
        if let Ok(current) = &mut self.status {
            *current = Some(status);
        }
    }

    pub fn finish_empty(&mut self, status: crate::Status) {
        self.finish_with(if status.code() == crate::Code::Ok {
            crate::Status::new(crate::Code::Internal, crate::Reason::UnaryResponse)
        } else {
            status
        });
    }

    pub fn is_finished(&self) -> bool {
        !matches!(self.status, Ok(None))
    }

    pub(in crate::server) fn is_failed(&self) -> bool {
        self.status.is_err()
    }

    fn fail(&mut self, status: crate::Status) {
        self.clear();
        self.status = Err(status);
    }

    pub fn push_message(&mut self, payload: Vec<u8>) {
        if self.status.is_ok()
            && let Err(error) = self.push_with(Source::<0>::Vector(payload))
        {
            self.fail(error.into_status());
        }
    }

    pub fn push(&mut self, payload: storage::Shared) {
        if self.status.is_ok()
            && let Err(error) = self.push_with(Source::<0>::Retained(payload))
        {
            self.fail(error.into_status());
        }
    }

    pub fn push_encoded<C: crate::Codec>(&mut self, codec: &mut C, message: &C::Encode) {
        if self.status.is_ok()
            && let Err(error) = self.encode(codec, message)
        {
            self.fail(error.into_status());
        }
    }

    pub fn try_encode<C: crate::Codec>(
        &mut self,
        codec: &mut C,
        message: &C::Encode,
    ) -> Result<Poll<()>, crate::Status> {
        if self.status.is_err() {
            return Err(Self::invalid(Reason::ReplyFailed));
        }
        match self.encode(codec, message) {
            Ok(()) => Ok(Poll::Ready(())),
            Err(PushError::Full | PushError::Credit(details::Credit::Limit { .. })) => {
                Ok(Poll::Pending)
            }
            Err(error) => Err(error.into_status()),
        }
    }

    fn encode<C: crate::Codec>(
        &mut self,
        codec: &mut C,
        item: &C::Encode,
    ) -> Result<(), PushError> {
        let empty = self.is_empty();
        codec.encode(item, Encode(self)).map_err(|status| {
            if empty {
                self.clear();
            }
            PushError::Status(status)
        })?
    }

    fn framed_len(
        position: &Position<'_>,
        limit: capacity::Count,
        len: usize,
    ) -> Result<usize, PushError> {
        let limit = limit.get();
        if len > limit {
            return Err(PushError::Status(crate::Status::from(
                message::Error::MessageTooLarge { len, max: limit },
            )));
        }
        if matches!(position, Position::Complete(_)) {
            return Err(PushError::Status(Self::invalid(Reason::OutputComplete)));
        }
        Ok(len + message::HEADER_LEN)
    }

    fn reserve(&mut self, len: usize) -> Result<credits::Admission<'_>, PushError> {
        let Self {
            output,
            position,
            message_limit: limit,
            wire_limit: wire,
            ..
        } = self;
        let staged = match output {
            Output::Exhausted => None,
            Output::Ready { staged, .. } => {
                let Some(staged) = staged.vacant() else {
                    return Err(PushError::Status(Self::invalid(Reason::ResponsePerTurn)));
                };
                Some(staged)
            }
        };
        let bytes = Self::framed_len(position, *limit, len)?;
        if bytes > *wire {
            return Err(PushError::Status(crate::Status::credit(
                Reason::PendingResponseCapacity,
                details::Credit::Limit {
                    account: details::Account::Charge,
                    required: bytes,
                    capacity: *wire,
                },
            )));
        }
        staged
            .ok_or(PushError::Full)?
            .try_grow(bytes, *wire, *wire)
            .map_err(PushError::Credit)
    }

    fn push_with<const N: usize>(&mut self, source: Source<'_, N>) -> Result<(), PushError> {
        let admit = self.reserve(source.len())?;
        let payload = source.try_build().map_err(PushError::Status)?;
        admit.write(payload);
        Ok(())
    }

    fn push_prost<M: prost::Message>(&mut self, message: &M) -> Result<(), PushError> {
        let len = crate::encode::length(message).map_err(PushError::Status)?;
        let admit = self.reserve(len as usize)?;
        let payload = crate::encode::owned(message, len).map_err(PushError::Status)?;
        admit.write(payload);
        Ok(())
    }

    fn clear(&mut self) {
        if let Output::Ready { staged, .. } = &mut self.output {
            staged.clear();
        }
    }

    pub fn len(&self) -> usize {
        usize::from(matches!(&self.output, Output::Ready { staged, .. } if !staged.is_empty()))
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn poll_ready(&self) -> Result<Poll<()>, crate::Status> {
        if self.status.is_err() {
            return Err(Self::invalid(Reason::ReplyFailed));
        }
        if !self.is_empty() {
            return Err(Self::invalid(Reason::ResponsePerTurn));
        }
        Self::framed_len(&self.position, self.message_limit, 0).map_err(PushError::into_status)?;
        match &self.output {
            Output::Exhausted => Ok(Poll::Pending),
            Output::Ready { staged, .. } => {
                match staged.check(message::HEADER_LEN, self.wire_limit, self.wire_limit) {
                    Ok(_) => Ok(Poll::Ready(())),
                    Err(details::Credit::Limit { .. }) => Ok(Poll::Pending),
                    Err(error) => Err(PushError::Credit(error).into_status()),
                }
            }
        }
    }

    pub(in crate::server) fn commit(
        place: o3::mem::slot::Occupied<'_, Self>,
        life: Lifecycle,
    ) -> Result<Option<schedule::WorkClass>, crate::Status> {
        let mut place = place.into_uninit();
        let source = place.get_mut().as_mut_ptr();
        // SAFETY: into_uninit preserves the initialized fields and consumes
        // the whole-value destructor. Each owned field is moved or dropped once.
        let metadata = unsafe { std::ptr::addr_of!((*source).metadata).read() };
        let trailers = unsafe { std::ptr::addr_of!((*source).trailers).read() };
        let position = unsafe { std::ptr::addr_of!((*source).position).read() };
        let output = unsafe { std::ptr::addr_of!((*source).output).read() };
        let ready = unsafe { std::ptr::addr_of!((*source).ready).read() };
        let open = matches!(life, Lifecycle::Open);
        // SAFETY: the status field is still initialized and exclusively owned here.
        let status = match (life, unsafe {
            &mut *std::ptr::addr_of_mut!((*source).status)
        }) {
            (Lifecycle::Open, Err(status)) => return Err(unsafe { std::ptr::read(status) }),
            (Lifecycle::Open, Ok(status)) => {
                unsafe { std::ptr::drop_in_place(status) };
                None
            }
            (_, Ok(None)) => None,
            (_, Ok(Some(status)) | Err(status)) => Some(unsafe { std::ptr::read(status) }),
        };
        if status.is_none() && !trailers.is_empty() {
            return Err(Self::invalid(Reason::TrailingMetadata));
        }
        let trailer = status
            .map(|status| pending::Trailer::new(status, trailers))
            .transpose()?;
        let message = match output {
            Output::Exhausted => None,
            Output::Ready { slot, staged } => staged
                .finish()
                .map(|(payload, credit)| (slot, payload, credit)),
        };
        let altered = message.is_some() || trailer.is_some() || open || !metadata.is_empty();
        let work = match position {
            Position::Vacant(slot) if altered => {
                let mut pending = pending::Pending::new(metadata);
                pending.trailer = trailer;
                *slot = Some(pending);
                Some(schedule::WorkClass::Control)
            }
            Position::Vacant(_) => None,
            Position::Complete(_) if altered => return Err(Self::invalid(Reason::OutputComplete)),
            Position::Complete(pending) => pending.work(ready),
            Position::Open(pending) => {
                if !metadata.is_empty() {
                    return Err(Self::invalid(Reason::MetadataCommitted));
                }
                let work = pending.work(ready).or_else(|| {
                    if message.is_some() {
                        Some(schedule::WorkClass::Data)
                    } else if trailer.is_some() {
                        Some(schedule::WorkClass::Control)
                    } else {
                        None
                    }
                });
                if let Some(trailer) = trailer {
                    pending.trailer = Some(trailer);
                }
                work
            }
        };
        if let Some((slot, payload, credit)) = message {
            slot.append(payload);
            credit.commit();
        }
        Ok(work)
    }
}

impl crate::encode::Sink for Encode<'_, '_> {
    type Output = Result<(), PushError>;

    fn try_write<const N: usize>(
        self,
        source: Option<buffer::raw::Slices<'_, N>>,
    ) -> Result<Self::Output, crate::Status> {
        Ok(self.0.push_with(Source::Slices(source)))
    }

    fn try_prost<M: prost::Message>(self, message: &M) -> Result<Self::Output, crate::Status> {
        Ok(self.0.push_prost(message))
    }
}

impl PushError {
    fn into_status(self) -> crate::Status {
        match self {
            Self::Full => crate::Status::new(
                crate::Code::ResourceExhausted,
                Reason::PendingResponseCapacity,
            ),
            Self::Credit(error) => crate::Status::credit(Reason::PendingResponseCapacity, error),
            Self::Status(status) => status,
        }
    }
}
